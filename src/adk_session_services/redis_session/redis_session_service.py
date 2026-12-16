"""Store Google ADK sessions, events, and shared state in versioned Redis keys."""

import json
import logging
import time
import uuid
from dataclasses import dataclass
from typing import Any, Optional

import redis.asyncio as aioredis
from google import adk
from google.adk.events.event import Event
from google.adk.sessions.base_session_service import (
    BaseSessionService,
    GetSessionConfig,
    ListSessionsResponse,
)
from google.adk.sessions.session import Session
from google.adk.sessions.state import State
from redis.asyncio.client import Redis as AsyncRedis

DEFAULT_PREFIX = "adk"
_MARKER_PREFIX = "redis-session:"


def _validate_version(version: str) -> str:
    """Check that the version can be used as a single Redis key segment."""
    if (
        not isinstance(version, str)
        or not version
        or version != version.strip()
        or ":" in version
    ):
        raise ValueError(
            "version must be a non-empty string without ':' or edge spaces"
        )
    return version


@dataclass(frozen=True)
class _SessionScope:
    """Build Redis keys and ADK sessions for one version, app, and user."""

    prefix: str
    version: str
    app_name: str
    user_id: str

    @property
    def app_root(self) -> str:
        return f"{self.prefix}:sessions:{self.version}:{self.app_name}"

    @property
    def user_root(self) -> str:
        return f"{self.app_root}:{self.user_id}"

    def session(
        self,
        session_id: str,
        last_update_time: float,
        state: Optional[dict[str, Any]] = None,
        events: Optional[list[Event]] = None,
    ) -> Session:
        session = Session(
            app_name=self.app_name,
            user_id=self.user_id,
            id=session_id,
            last_update_time=last_update_time,
            state=state or {},
            events=events or [],
        )
        # ADK's buffered writer copies this private marker when rebuilding a
        # session. It preserves the version without adding it to state or JSON.
        session._storage_update_marker = (
            f"{_MARKER_PREFIX}{self.version}:{last_update_time}"
        )
        return session

    def meta(self, session_id: str) -> str:
        return f"{self.user_root}:{session_id}:meta"

    def state(self, session_id: str) -> str:
        return f"{self.user_root}:{session_id}:state"

    def events(self, session_id: str) -> str:
        return f"{self.user_root}:{session_id}:events"

    @property
    def sessions(self) -> str:
        return f"{self.user_root}:sessions"

    @property
    def app_state(self) -> str:
        return f"{self.app_root}:app_state"

    @property
    def user_state(self) -> str:
        return f"{self.user_root}:user_state"


class RedisSessionService(BaseSessionService):
    """Persist ADK sessions in Redis and isolate shared state by version.

    The default namespace uses the full installed google-adk version. A version
    supplied to a single operation leaves the service default unchanged.
    """

    def __init__(
        self,
        redis_url: str,
        prefix: str = DEFAULT_PREFIX,
        *,
        version: Optional[str] = None,
        **kwargs: Any,
    ) -> None:
        """Configure the Redis client and the default session namespace.

        Args:
            redis_url: Connection URL for the asynchronous Redis client.
            prefix: First segment of every Redis key. Defaults to "adk".
            version: Optional namespace label without colons or outer whitespace.
            **kwargs: Options passed to redis.asyncio.from_url. Keep
                decode_responses=False because the service expects bytes.
        """
        self.logger = logging.getLogger(__name__)
        self.version = _validate_version(
            adk.__version__ if version is None else version
        )
        self.client: AsyncRedis = aioredis.from_url(redis_url, **kwargs)
        self.prefix = prefix

    def _scope(
        self, app_name: str, user_id: str, version: Optional[str]
    ) -> _SessionScope:
        resolved = self.version if version is None else _validate_version(version)
        return _SessionScope(self.prefix, resolved, app_name, user_id)

    async def create_session(
        self,
        *,
        app_name: str,
        user_id: str,
        state: Optional[dict[str, Any]] = None,
        session_id: Optional[str] = None,
        version: Optional[str] = None,
    ) -> Session:
        """Create a session and merge in the current app and user state.

        Omit session_id to generate a new ID. Reusing an ID in the same scope
        replaces the session state and clears its event history.
        """
        scope = self._scope(app_name, user_id, version)
        sid = session_id or uuid.uuid4().hex
        now = time.time()
        await self.client.hset(
            scope.meta(sid), mapping={"id": sid, "last_update_time": now}
        )
        await self.client.set(scope.state(sid), json.dumps(state or {}))
        await self.client.delete(scope.events(sid))
        await self.client.sadd(scope.sessions, sid)

        session = scope.session(sid, now, state)
        return await self._merge_state(scope, session)

    async def get_session(
        self,
        *,
        app_name: str,
        user_id: str,
        session_id: str,
        config: Optional[GetSessionConfig] = None,
        version: Optional[str] = None,
    ) -> Optional[Session]:
        """Load a session with shared state, or return None if it is missing.

        The event filter includes the timestamp boundary and applies the
        recent-event limit after filtering. The state always reflects the
        full session, regardless of which events are returned.
        """
        scope = self._scope(app_name, user_id, version)
        meta = await self.client.hgetall(scope.meta(session_id))
        if not meta:
            return None
        last = float(meta.get(b"last_update_time", b"0"))
        state = json.loads(await self.client.get(scope.state(session_id)) or b"{}")
        raw = await self.client.lrange(scope.events(session_id), 0, -1)
        events = []
        for item in raw:
            try:
                events.append(Event.model_validate_json(item.decode()))
            except Exception as exc:
                self.logger.warning("Failed to parse event, skipping: %s", exc)

        if config:
            if config.after_timestamp is not None:
                events = [e for e in events if e.timestamp >= config.after_timestamp]
            if config.num_recent_events is not None:
                events = events[-config.num_recent_events :]

        session = scope.session(session_id, last, state, events)
        return await self._merge_state(scope, session)

    async def list_sessions(
        self,
        *,
        app_name: str,
        user_id: Optional[str] = None,
        version: Optional[str] = None,
    ) -> ListSessionsResponse:
        """List one user's sessions by ID, omitting state and events.

        Raises:
            NotImplementedError: If user_id is omitted.
        """
        if user_id is None:
            raise NotImplementedError("Redis session listing requires user_id")
        scope = self._scope(app_name, user_id, version)
        ids = await self.client.smembers(scope.sessions)
        sessions: list[Session] = []
        for sid in sorted(item.decode() for item in ids):
            last = await self.client.hget(scope.meta(sid), "last_update_time")
            sessions.append(scope.session(sid, float(last or b"0")))
        return ListSessionsResponse(sessions=sessions)

    async def delete_session(
        self,
        *,
        app_name: str,
        user_id: str,
        session_id: str,
        version: Optional[str] = None,
    ) -> None:
        """Remove a session and its index entry, preserving app and user state."""
        scope = self._scope(app_name, user_id, version)
        async with self.client.pipeline(transaction=True) as pipe:
            pipe.delete(
                scope.meta(session_id),
                scope.state(session_id),
                scope.events(session_id),
            )
            pipe.srem(scope.sessions, session_id)
            await pipe.execute()

    async def append_event(
        self, session: Session, event: Event, *, version: Optional[str] = None
    ) -> Event:
        """Append a complete event and persist its state changes.

        Partial events pass through unchanged. For a deserialized session,
        supply its original version if it differs from the service default.

        Raises:
            ValueError: If the version is invalid or conflicts with the session,
                the session is missing, or Redis has a newer update timestamp.
        """
        if event.partial:
            return event
        marker = getattr(session, "_storage_update_marker", None)
        if marker and marker.startswith(_MARKER_PREFIX):
            bound_version = marker.removeprefix(_MARKER_PREFIX).partition(":")[0]
            if version is not None and version != bound_version:
                raise ValueError("version does not match the session")
            version = bound_version
        scope = self._scope(session.app_name, session.user_id, version)
        mkey = scope.meta(session.id)
        stored = await self.client.hget(mkey, "last_update_time")
        if stored is None:
            raise ValueError("session not found in the selected version")
        if float(stored) > session.last_update_time:
            raise ValueError("stale session")

        # ADK applies the delta to the in-memory session. Copy shared values
        # to separate hashes so other sessions can see them on their next read.
        new_event = await super().append_event(session=session, event=event)
        if event.actions and event.actions.state_delta:
            for key, value in event.actions.state_delta.items():
                if key.startswith(State.APP_PREFIX):
                    await self.client.hset(
                        scope.app_state,
                        key.removeprefix(State.APP_PREFIX),
                        json.dumps(value),
                    )
                elif key.startswith(State.USER_PREFIX):
                    await self.client.hset(
                        scope.user_state,
                        key.removeprefix(State.USER_PREFIX),
                        json.dumps(value),
                    )

        await self.client.rpush(scope.events(session.id), new_event.model_dump_json())
        await self.client.set(scope.state(session.id), json.dumps(session.state))
        await self.client.hset(mkey, "last_update_time", str(session.last_update_time))
        return new_event

    async def _merge_state(self, scope: _SessionScope, session: Session) -> Session:
        """Restore ADK prefixes and let shared values override the saved snapshot."""
        for key, state_prefix in (
            (scope.app_state, State.APP_PREFIX),
            (scope.user_state, State.USER_PREFIX),
        ):
            data = await self.client.hgetall(key)
            for name, value in data.items():
                name = name.decode() if isinstance(name, bytes) else name
                session.state[state_prefix + name] = json.loads(value)
        return session
