"""Version isolation against a disposable Redis server."""

import asyncio
import os
import shutil
import subprocess
import tempfile
import time
from pathlib import Path

import pytest
import pytest_asyncio
import redis
from google import adk
from google.adk.events.event import Event
from google.adk.events.event_actions import EventActions
from google.adk.sessions.session import Session

from adk_session_services import RedisSessionService

USER = {"app_name": "app", "user_id": "user"}
KEY = {**USER, "session_id": "shared-id"}


@pytest.fixture(scope="module")
def redis_url():
    executable = os.environ.get("REDIS_SERVER") or shutil.which("redis-server")
    if not executable or os.name != "posix":
        pytest.skip("Integration tests require redis-server and Unix sockets")
    with tempfile.TemporaryDirectory(dir="/tmp") as directory:
        socket = Path(directory) / "redis.sock"
        url = f"unix://{socket}"
        with subprocess.Popen(
            [
                executable,
                "--port",
                "0",
                "--unixsocket",
                str(socket),
                "--unixsocketperm",
                "700",
                "--save",
                "",
                "--appendonly",
                "no",
            ],
            cwd=directory,
            stdout=subprocess.DEVNULL,
        ) as process:
            try:
                with redis.Redis.from_url(url) as client:
                    for _ in range(100):
                        if process.poll() is not None:
                            pytest.fail("Redis exited during startup")
                        if socket.exists() and client.ping():
                            break
                        time.sleep(0.05)
                    else:
                        pytest.fail("Redis did not start")
                yield url
            finally:
                process.terminate()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()


@pytest_asyncio.fixture
async def service(redis_url, request):
    instance = RedisSessionService(redis_url, prefix=request.node.name)
    try:
        yield instance
    finally:
        await instance.client.aclose()


def event(value):
    return Event(
        author="user",
        invocation_id="test",
        actions=EventActions(
            state_delta={"app:theme": value, "user:lang": value, "step": value}
        ),
    )


@pytest.mark.parametrize("version", ["", " ", "v:1", " v1", "v1 "])
def test_invalid_default_version(version):
    with pytest.raises(ValueError, match="version"):
        RedisSessionService("redis://localhost", version=version)


@pytest.mark.asyncio
async def test_default_uses_installed_adk_and_ignores_legacy_keys(service):
    legacy = f"{service.prefix}:sessions:app:user:shared-id:meta"
    await service.client.hset(legacy, "last_update_time", "123")
    assert await service.get_session(**KEY) is None
    s = await service.create_session(**KEY)
    assert service.version == adk.__version__
    assert "version" not in s.model_dump()
    assert s.state == {}
    assert (await service.get_session(**KEY, version=adk.__version__)).id == s.id
    await service.delete_session(**KEY)
    assert await service.client.hget(legacy, "last_update_time") == b"123"


@pytest.mark.asyncio
async def test_same_ids_are_independent_across_versions(service):
    a, b = await asyncio.gather(
        service.create_session(**KEY, state={"initial": "a"}, version="v1"),
        service.create_session(**KEY, state={"initial": "b"}, version="v2"),
    )
    first, second = event("one"), event("two")
    await asyncio.gather(
        service.append_event(a, first), service.append_event(b, second)
    )
    assert await service.get_session(**KEY) is None
    assert (await service.list_sessions(**USER)).sessions == []
    for version, initial, expected in (("v1", "a", first), ("v2", "b", second)):
        loaded = await service.get_session(**KEY, version=version)
        assert loaded.events == [expected]
        assert loaded.state == {"initial": initial, **expected.actions.state_delta}
        listed = await service.list_sessions(**USER, version=version)
        assert [s.id for s in listed.sessions] == [KEY["session_id"]]

    await service.delete_session(**KEY, version="v1")
    assert await service.get_session(**KEY, version="v1") is None
    assert (await service.list_sessions(**USER, version="v1")).sessions == []
    assert (await service.get_session(**KEY, version="v2")).events == [second]
    assert len((await service.list_sessions(**USER, version="v2")).sessions) == 1


@pytest.mark.asyncio
async def test_shared_state_stays_in_its_version(service):
    s = await service.create_session(**KEY, version="v1")
    await service.append_event(s, event("first"))
    same = await service.create_session(**USER, version="v1")
    other_user = await service.create_session(
        app_name="app", user_id="other", version="v1"
    )
    isolated = await service.create_session(**USER, version="v2")
    assert same.state == {"app:theme": "first", "user:lang": "first"}
    assert other_user.state == {"app:theme": "first"}
    assert isolated.state == {}
    assert (await service.get_session(**KEY, version="v1")).state["step"] == "first"


@pytest.mark.asyncio
async def test_override_is_local_and_survives_reloads(service, redis_url):
    other = RedisSessionService(redis_url, prefix=service.prefix, version="custom")
    try:
        await service.create_session(**KEY)
        await other.create_session(**KEY)
        custom = await service.get_session(**KEY, version="custom")
        assert custom is not None
        await service.append_event(custom.model_copy(deep=True), event("custom"))
        assert (await other.get_session(**KEY)).state["step"] == "custom"
        assert (await service.get_session(**KEY)).state == {}
        await other.delete_session(**KEY)
        assert await service.get_session(**KEY, version="custom") is None
        assert await service.get_session(**KEY) is not None
    finally:
        await other.client.aclose()


@pytest.mark.asyncio
async def test_explicit_version_must_match_bound_session(service):
    s = await service.create_session(**KEY, version="one")
    await service.create_session(**KEY, version="two")
    with pytest.raises(ValueError, match="version"):
        await service.append_event(s, event("wrong"), version="two")
    assert s.events == []
    assert (await service.get_session(**KEY, version="two")).events == []
    await service.append_event(s, event("ok"), version="one")
    assert len((await service.get_session(**KEY, version="one")).events) == 1


@pytest.mark.asyncio
async def test_missing_version_cannot_be_created_by_append(service):
    original = await service.create_session(**KEY, version="old")
    plain = Session.model_validate(original.model_dump())
    with pytest.raises(ValueError, match="not found"):
        await service.append_event(plain, event("wrong"), version="missing")
    assert await service.get_session(**KEY, version="missing") is None
    await service.append_event(plain, event("ok"), version="old")
    assert len((await service.get_session(**KEY, version="old")).events) == 1


@pytest.mark.asyncio
async def test_invalid_override_never_writes(service):
    with pytest.raises(ValueError, match="version"):
        await service.create_session(**KEY, version="broken:version")
    assert (await service.list_sessions(**USER)).sessions == []


@pytest.mark.asyncio
async def test_buffered_adk_write_keeps_the_created_version(service):
    from google.adk import sessions

    if not hasattr(sessions, "BufferedSessionService"):
        pytest.skip("Installed ADK has no BufferedSessionService")
    await service.create_session(**KEY)
    buffer = sessions.BufferedSessionService(service)
    try:
        custom = await buffer.create_session(**KEY, version="buffer-test")
        await buffer.append_event(custom, event("buffered"))
        await buffer.flush()
        assert (await service.get_session(**KEY)).events == []
        loaded = await service.get_session(**KEY, version="buffer-test")
        assert loaded.state["step"] == "buffered"
        assert len(loaded.events) == 1
    finally:
        await buffer.close()
