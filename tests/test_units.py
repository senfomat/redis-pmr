import asyncio
import logging
import operator
from collections.abc import AsyncIterator
from pathlib import Path

import pytest
from pydantic import ValidationError

from redis_pmr.backoff import ExponentialBackoff
from redis_pmr.buffer import CoalescingBuffer, TargetSet, merge_targets
from redis_pmr.clients import client_db, create_client, redact_url
from redis_pmr.config import (
    BackoffConfig,
    Credentials,
    LocalConfig,
    NodeConfig,
    ReplicationConfig,
    Settings,
    format_version,
    load_settings,
    parse_version,
    url_has_credentials,
)
from redis_pmr.events import EventAction, classify
from redis_pmr.identity import LocalIdentity, remote_nodes
from redis_pmr.mutation_io import Mutation, echo_marker, echo_marker_ttl_ms
from redis_pmr.preflight import (
    ServerInfo,
    Status,
    judge_local,
    judge_target,
)
from redis_pmr.reconcile import Reconciler
from redis_pmr.target import TargetReplicator, TargetState


CONFIG = """
[replication]
patterns = ["test:*"]

[[nodes]]
name = "a"
url = "redis://a:6379/0"

[[nodes]]
name = "b"
url = "redis://b:6379/0"
"""


@pytest.mark.parametrize(
    ("event", "action"),
    [
        ("set", EventAction.SYNC),
        ("del", EventAction.SYNC),
        ("expire", EventAction.SYNC),
        ("hset", EventAction.SYNC),
        ("rename_from", EventAction.SYNC),
        ("some_future_event", EventAction.SYNC),
        ("restore", EventAction.IGNORE),
        ("expired", EventAction.IGNORE),
        ("evicted", EventAction.IGNORE),
        ("new", EventAction.IGNORE),
    ],
)
def test_classify(event: str, action: EventAction) -> None:
    assert classify(event) is action


LOCAL = ServerInfo((8, 0, 0), "local")


@pytest.mark.parametrize(
    ("flags", "manage", "status"),
    [
        ("Kg$lshzt", False, Status.OK),
        ("KEA", False, Status.OK),
        ("AK", True, Status.OK),
        ("g$lshztKE", False, Status.OK),
        ("", True, Status.FIXABLE),
        ("Ex", True, Status.FIXABLE),
        ("Kg$", True, Status.FIXABLE),
        ("Kg$", False, Status.REJECTED),
        ("", False, Status.REJECTED),
    ],
)
def test_judge_local_flags(flags: str, *, manage: bool, status: Status) -> None:
    verdict = judge_local(LOCAL, flags, minimum=(7, 0), manage=manage)
    assert verdict.status is status


def test_judge_local_messages_and_version() -> None:
    fixable = judge_local(LOCAL, "Kg$", minimum=(7, 0), manage=True)
    assert "missing 'lshzt' (will be set)" in fixable.message

    disabled = judge_local(LOCAL, "", minimum=(7, 0), manage=False)
    assert "manage_notify_config is disabled" in disabled.message

    old = judge_local(ServerInfo((6, 2, 14), "x"), "AK", minimum=(7, 0), manage=True)
    assert old.status is Status.REJECTED
    assert "too old" in old.message


def test_judge_target() -> None:
    old = ServerInfo((7, 2, 0), "x")
    same_minor = ServerInfo((8, 0, 9), "z")

    assert judge_target(LOCAL, same_minor, minimum=(7, 0)).status is Status.OK
    assert judge_target(None, old, minimum=(7, 0)).status is Status.OK

    cannot_restore = judge_target(LOCAL, old, minimum=(7, 0))
    assert cannot_restore.status is Status.REJECTED
    assert "cannot RESTORE" in cannot_restore.message

    too_old = judge_target(None, old, minimum=(8, 0))
    assert too_old.status is Status.REJECTED
    assert "too old" in too_old.message

    same_run_id = ServerInfo((8, 0, 0), "local")
    assert judge_target(LOCAL, same_run_id, minimum=(7, 0)).status is Status.SELF
    # Unknown run ids never identify a server as ourselves.
    unknown = ServerInfo((8, 0, 0), None)
    assert judge_target(unknown, unknown, minimum=(7, 0)).status is Status.OK


async def test_retry_after_logs_first_failure_loudly(
    caplog: pytest.LogCaptureFixture,
) -> None:
    backoff = ExponentialBackoff(BackoffConfig(initial=0.001, maximum=0.001))
    caplog.set_level(logging.DEBUG, logger="redis_pmr.backoff")
    error = OSError("down")

    await backoff.retry_after(error, "[b]")
    await backoff.retry_after(error, "[b]")
    await backoff.retry_after(error, "[b]", loud=True)

    assert [(r.levelno, r.getMessage()) for r in caplog.records] == [
        (logging.WARNING, "[b] connection problem: down"),
        (logging.DEBUG, "[b] still unreachable: down"),
        (logging.WARNING, "[b] connection problem: down"),
    ]
    assert backoff.attempt == 3

    backoff.reset()
    await backoff.retry_after(error, "x")
    assert caplog.records[-1].levelno == logging.WARNING


def test_versions() -> None:
    assert parse_version("8.10.2") == (8, 10, 2)
    assert format_version((8, 10, 2)) == "8.10.2"


def test_merge_targets() -> None:
    assert merge_targets(None, frozenset({"a"})) is None
    assert merge_targets(frozenset({"a"}), frozenset({"b"})) == {"a", "b"}


async def test_buffer_coalesces_and_moves_to_end() -> None:
    buffer: CoalescingBuffer[str, int] = CoalescingBuffer()
    buffer.put("a", 1)
    buffer.put("b", 1)
    buffer.put("a", 2)
    assert await buffer.drain(10) == [("b", 1), ("a", 2)]
    assert len(buffer) == 0


async def test_buffer_merge_and_overflow() -> None:
    buffer: CoalescingBuffer[str, int] = CoalescingBuffer(
        max_size=2, merge=operator.add
    )
    assert buffer.put("a", 1)
    assert buffer.put("b", 1)
    assert not buffer.put("c", 1)
    assert buffer.put("a", 5)
    assert buffer.take(10) == [("b", 1), ("a", 6)]


async def test_buffer_requeue_keeps_newer_value() -> None:
    buffer: CoalescingBuffer[str, int] = CoalescingBuffer()
    buffer.put("a", 1)
    buffer.put("b", 1)
    batch = buffer.take(2)
    buffer.put("b", 2)
    buffer.put("c", 1)
    buffer.requeue(batch)
    assert buffer.take(10) == [("a", 1), ("b", 2), ("c", 1)]


async def test_buffer_drain_waits() -> None:
    buffer: CoalescingBuffer[str, int] = CoalescingBuffer()
    task = asyncio.create_task(buffer.drain(1))
    await asyncio.sleep(0.01)
    assert not task.done()
    buffer.put("x", 1)
    assert await task == [("x", 1)]


def test_backoff_grows_and_resets() -> None:
    backoff = ExponentialBackoff(BackoffConfig(initial=1.0, maximum=4.0, factor=2.0))
    delays = [backoff.next_delay() for _ in range(5)]
    assert 0.5 <= delays[0] <= 1.0
    assert all(delay <= 4.0 for delay in delays)
    assert delays[-1] >= 2.0
    backoff.reset()
    assert backoff.next_delay() <= 1.0


async def test_overflow_reconcile_while_connected(tmp_path: Path) -> None:
    path = tmp_path / "pmr.toml"
    path.write_text(
        CONFIG.replace('["test:*"]', '["test:*"]\nmax_pending_per_target = 2')
    )
    settings = load_settings(path)
    requested: list[str] = []
    reconciled = asyncio.Event()

    def request(name: str) -> None:
        requested.append(name)
        reconciled.set()

    target = TargetReplicator(settings.nodes[1], settings, LocalIdentity(), request)
    target.state = TargetState.ACTIVE

    for key in ("test:1", "test:2", "test:3"):
        target.submit(Mutation(key, b"x"))

    assert target.dropped == 1

    async def apply(_client: object, _mutations: list[Mutation]) -> None:
        await asyncio.sleep(0)

    target._apply = apply  # type: ignore[method-assign]  # ruff: ignore[private-member-access]
    task = asyncio.create_task(target._replicate(None))  # type: ignore[arg-type]  # ruff: ignore[private-member-access]

    async with asyncio.timeout(1):
        await reconciled.wait()

    task.cancel()
    assert requested == ["b"]
    assert target.pending == 0


class FlakyScanClient:
    """Fails its first SCAN, then yields one key and a non-UTF-8 key."""

    def __init__(self) -> None:
        self.calls = 0

    async def scan_iter(self, **_kwargs: object) -> AsyncIterator[bytes]:
        self.calls += 1

        if self.calls == 1:
            msg = "down"
            raise OSError(msg)

        yield b"test:1"
        yield b"test:\xff"


async def test_reconciler_merges_requests_and_retries(tmp_path: Path) -> None:
    path = tmp_path / "pmr.toml"
    path.write_text(f"{CONFIG}\n[backoff]\ninitial = 0.001\nmaximum = 0.001\n")
    settings = load_settings(path)
    dirty: CoalescingBuffer[str, TargetSet] = CoalescingBuffer(merge=merge_targets)
    client = FlakyScanClient()
    reconciler = Reconciler(settings, client, dirty)  # type: ignore[arg-type]
    reconciler.request_for("a")
    reconciler.request_for("b")
    task = asyncio.create_task(reconciler.run())

    async with asyncio.timeout(1):
        while not reconciler.reconciled:  # ruff: ignore[async-busy-wait]
            await asyncio.sleep(0.001)

    task.cancel()
    assert client.calls == 2
    assert reconciler.reconciled == 1
    assert dirty.take(10) == [("test:1", frozenset({"a", "b"}))]


def test_load_settings(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    path = tmp_path / "pmr.toml"
    path.write_text(CONFIG)
    settings = load_settings(path)
    assert settings.node is None
    assert settings.local.url == "redis://localhost:6379/0"
    assert [node.name for node in remote_nodes(settings.nodes, "a")] == ["b"]

    monkeypatch.setenv("PMR_NODE", "b")
    monkeypatch.setenv("PMR_LOCAL__URL", "redis://other:6380/1")
    settings = load_settings(path)
    assert settings.node == "b"
    assert settings.local.url == "redis://other:6380/1"
    assert load_settings(path, node="a").node == "a"


def test_settings_validation(tmp_path: Path) -> None:
    path = tmp_path / "pmr.toml"
    path.write_text(CONFIG)

    with pytest.raises(ValidationError, match="not defined"):
        load_settings(path, node="zzz")

    path.write_text(CONFIG + '\n[[nodes]]\nname = "a"\nurl = "redis://x:1/0"\n')

    with pytest.raises(ValidationError, match="duplicate"):
        load_settings(path)

    path.write_text(CONFIG.replace("redis://a", "http://a"))

    with pytest.raises(ValidationError, match="URL must start"):
        load_settings(path)

    for patterns in ('["*"]', '["pmr:*"]', '["pmr:echo:x:*"]'):
        path.write_text(CONFIG.replace('["test:*"]', patterns))

        with pytest.raises(ValidationError, match="echo_marker_prefix"):
            load_settings(path)

    path.write_text(CONFIG.replace('["test:*"]', '["session:*", "lock:?"]'))
    settings = load_settings(path)
    assert echo_marker(settings.replication, "session:1") == "pmr:echo:session:1"
    assert echo_marker_ttl_ms(settings.replication) == 10_000


@pytest.mark.parametrize(
    ("url", "db"),
    [
        ("unix:///run/redis/redis.sock?db=3", 3),
        ("redis://localhost:6379/2", 2),
        ("rediss://user:pw@host:6380/0", 0),
    ],
)
async def test_create_client_builds_connections(url: str, db: int) -> None:
    # Unix socket connections reject TCP keepalive arguments; constructing a
    # connection (without connecting) catches that.
    settings = _settings(url)
    client = create_client(settings.local, settings, retry=False)
    client.connection_pool.make_connection()
    assert client_db(client) == db
    await client.aclose()


def _settings(local_url: str = "redis://localhost/0", **extra: object) -> Settings:
    return Settings(
        local=LocalConfig(url=local_url),
        replication=ReplicationConfig(patterns=["x:*"]),
        nodes=[NodeConfig(name="a", url="redis://a/0")],
        **extra,
    )


@pytest.mark.parametrize(
    ("url", "expected"),
    [
        ("redis://host:6379/0", False),
        ("redis://:pw@host:6379/0", True),
        ("redis://user@host:6379/0", True),
        ("unix:///run/redis.sock?db=0&password=pw", True),
        ("unix:///run/redis.sock?db=0", False),
    ],
)
def test_url_has_credentials(url: str, *, expected: bool) -> None:
    assert url_has_credentials(url) is expected


def test_credentials_resolution() -> None:
    settings = _settings(auth=Credentials(username="pmr", password="shared"))
    own = NodeConfig(name="b", url="redis://b/0", password="own")
    in_url = NodeConfig(name="c", url="redis://u:inurl@c/0", password="ignored")

    default = settings.credentials_for(NodeConfig(name="a", url="redis://a/0"))
    assert default.username == "pmr"
    assert default.password is not None
    assert default.password.get_secret_value() == "shared"

    # Field-wise: own password, username still from [auth].
    resolved = settings.credentials_for(own)
    assert resolved.username == "pmr"
    assert resolved.password is not None
    assert resolved.password.get_secret_value() == "own"

    assert settings.credentials_for(in_url) == Credentials()


async def test_create_client_passes_credentials() -> None:
    settings = _settings(auth=Credentials(username="pmr", password="shared"))
    configured = create_client(settings.local, settings, retry=False)
    from_url = create_client(
        NodeConfig(name="c", url="redis://u:inurl@c/0"), settings, retry=False
    )

    assert configured.connection_pool.connection_kwargs["username"] == "pmr"
    assert configured.connection_pool.connection_kwargs["password"] == "shared"
    assert from_url.connection_pool.connection_kwargs["username"] == "u"
    assert from_url.connection_pool.connection_kwargs["password"] == "inurl"

    await configured.aclose()
    await from_url.aclose()


def test_secrets_are_not_exposed(tmp_path: Path) -> None:
    settings = _settings(auth=Credentials(password="topsecret"))
    assert "topsecret" not in repr(settings)
    assert "topsecret" not in str(settings.model_dump())

    path = tmp_path / "pmr.toml"
    path.write_text(
        CONFIG.replace("redis://a:6379", "http://:topsecret@a:6379")
        + '\n[auth]\npassword = "topsecret"\n'
    )

    with pytest.raises(ValidationError) as error:
        load_settings(path)

    assert "topsecret" not in str(error.value)


def test_env_password(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    path = tmp_path / "pmr.toml"
    path.write_text(CONFIG)
    monkeypatch.setenv("PMR_AUTH__PASSWORD", "fromenv")
    monkeypatch.setenv("PMR_LOCAL__USERNAME", "localuser")
    settings = load_settings(path)
    local = settings.credentials_for(settings.local)
    assert local.username == "localuser"
    assert local.password is not None
    assert local.password.get_secret_value() == "fromenv"


@pytest.mark.parametrize(
    ("url", "expected"),
    [
        ("rediss://user:pw@host:6380/0", "rediss://***@host:6380/0"),
        ("redis://:pw@host:6379/0", "redis://***@host:6379/0"),
        ("unix:///run/redis.sock", "unix:///run/redis.sock"),
        (
            "unix://pmr@/run/redis.sock?db=0&password=s3cret",
            "unix://***@/run/redis.sock?db=0&password=***",
        ),
        (
            "redis://host:6379/0?username=u&password=s3cret",
            "redis://host:6379/0?username=***&password=***",
        ),
    ],
)
def test_redact_url(url: str, expected: str) -> None:
    assert redact_url(url) == expected
