# adk-session-services

`RedisSessionService` implements `BaseSessionService` for
[Google's Agent Development Kit (ADK)](https://github.com/google/adk-python).
It stores session state and event history in Redis and lets sessions share
state within an app or a user account. Firestore support is planned.

## Installation

You need Python 3.10 or later and a running Redis server.

```bash
python -m pip install adk-session-services
```

To use the code in this checkout, run `python -m pip install .` from the
repository root.

## Quick start

This script creates a session, records a state change, and reads it back.
It assumes Redis is listening on `localhost:6379`.

```python
import asyncio

from google.adk.events import Event, EventActions

from adk_session_services import RedisSessionService


async def main():
    service = RedisSessionService("redis://localhost:6379")
    user = {"app_name": "my-app", "user_id": "user-123"}
    try:
        session = await service.create_session(**user)
        event = Event(
            author="user",
            invocation_id="turn-1",
            actions=EventActions(state_delta={"step": 1}),
        )
        await service.append_event(session, event)

        loaded = await service.get_session(**user, session_id=session.id)
        assert loaded is not None
        print(loaded.state["step"])  # 1
    finally:
        await service.client.aclose()


asyncio.run(main())
```

**Use `get_session` to resume a conversation.** Calling `create_session` with
an existing ID for the same app, user, and version replaces the session state
and clears its event history.

## Reading and updating sessions

- `get_session` returns `None` for a missing session. To limit the history, pass
  a `GetSessionConfig` from `google.adk.sessions.base_session_service`. The service
  includes events at or after `after_timestamp`, then keeps the last
  `num_recent_events` matches. Filtering leaves the current state intact.
- `list_sessions` requires `app_name` and `user_id`. Its `.sessions` list is sorted
  by session ID and omits state and events.
- `append_event` ignores partial events. It raises `ValueError` if the session is
  missing or Redis has a newer `last_update_time`. Reload a stale session before
  applying further changes.
- `delete_session` removes the session and its events. Shared state survives
  deletion.

### Shared state

Use `EventActions(state_delta=...)` to update shared values. The key prefix
determines which sessions see the change within a version.

| Example key | Visible to |
| --- | --- |
| `step` | The current session |
| `user:language` | All sessions for the same user in this app |
| `app:theme` | All users of this app |

The initial `state` passed to `create_session` only seeds that session.
When you create or load a session, current shared values take precedence over
matching keys in its saved state. State values must be JSON serializable.

## Version isolation

By default, the full installed `google-adk` version selects the Redis namespace.
Even a patch upgrade selects a separate set of session IDs, events, and shared
state. For example, ADK 1.28.1 uses `adk:sessions:1.28.1:`.

To keep a stable namespace across compatible ADK releases, set `version` on
the service you pass to the ADK Runner. Check event compatibility before
sharing data across releases.

```python
service = RedisSessionService("redis://localhost:6379", version="chat-v1")
```

You can also pass `version` to `create_session`, `get_session`, `list_sessions`,
or `delete_session` for one call. For example, this function reads a different
namespace without changing the service default.

```python
async def load_previous_chat(service):
    return await service.get_session(
        app_name="my-app", user_id="user-123", session_id="chat-1", version="chat-v0"
    )
```

`append_event` uses the version attached to the session. A conflicting
`version` raises `ValueError`. Session JSON omits this binding. After
deserialization, pass the original `version` explicitly or reload the session
from its original namespace.

Changing versions leaves existing keys in place. You must migrate legacy keys
that lack a version segment before the service can read them.

## Redis key schema

Each key starts with `{prefix}:sessions:{version}:`. The default `prefix` is
`adk`. The service rejects empty version labels, labels containing a colon,
and labels with leading or trailing whitespace. Keep colons out of app names,
user IDs, and session IDs because they separate key segments. Leave
`decode_responses=False` so the Redis client returns bytes.

| Key suffix | Redis type | Contents |
| --- | --- | --- |
| `{app}:{user}:{session}:meta` | Hash | `id` and `last_update_time` |
| `{app}:{user}:{session}:state` | String | JSON snapshot of session state |
| `{app}:{user}:{session}:events` | List | JSON events in append order |
| `{app}:{user}:sessions` | Set | Session IDs for this user and app |
| `{app}:app_state` | Hash | App values keyed without `app:` |
| `{app}:{user}:user_state` | Hash | User values keyed without `user:` |

## Development

```bash
python -m pip install -e ".[dev,test]"
python -m pytest -rs
```

Integration tests launch a temporary Redis server on a Unix socket. They
require a POSIX system with `redis-server` on `PATH` or `REDIS_SERVER` set to
the executable path. Pytest reports skipped tests when prerequisites are missing.

```bash
isort src/
black src/
mypy src/
```

## License

[MIT](LICENSE)
