from pathlib import Path

import pytest
from redis.asyncio import Redis

from redis_pmr.config import ReplicationConfig
from redis_pmr.mutation_io import (
    Mutation,
    echo_marker,
    read_mutations,
    write_mutations,
)

from .conftest import RedisServer, write_settings


@pytest.fixture
def replication(tmp_path: Path, servers: list[RedisServer]) -> ReplicationConfig:
    return write_settings(tmp_path / "pmr.toml", servers).replication


async def test_value_round_trip_keeps_expiry(
    clients: dict[str, Redis], replication: ReplicationConfig
) -> None:
    await clients["a"].set("test:k", "v", px=60_000)
    [mutation] = await read_mutations(clients["a"], ["test:k"], replication)
    assert mutation is not None
    assert mutation.payload is not None
    assert mutation.expire_at_ms > 0

    assert await write_mutations(clients["b"], [mutation], replication) == [None]
    assert await clients["b"].get("test:k") == b"v"
    assert await clients["b"].pexpiretime("test:k") == mutation.expire_at_ms


async def test_deleted_key_reads_as_delete(
    clients: dict[str, Redis], replication: ReplicationConfig
) -> None:
    [mutation] = await read_mutations(clients["a"], ["test:gone"], replication)
    assert mutation == Mutation("test:gone", None)


async def test_written_delete_is_read_back_as_echo_once(
    clients: dict[str, Redis], replication: ReplicationConfig
) -> None:
    await clients["b"].set("test:k", "v")
    await write_mutations(clients["b"], [Mutation("test:k", None)], replication)
    assert await clients["b"].exists("test:k") == 0

    assert await read_mutations(clients["b"], ["test:k"], replication) == [None]
    # The marker was consumed: a later genuine deletion is not suppressed.
    assert await read_mutations(clients["b"], ["test:k"], replication) == [
        Mutation("test:k", None)
    ]


async def test_restore_clears_stale_marker(
    clients: dict[str, Redis], replication: ReplicationConfig
) -> None:
    await clients["b"].set(echo_marker(replication, "test:k"), b"1")
    mutation = Mutation("test:k", await _dump(clients["a"], "test:k"))
    await write_mutations(clients["b"], [mutation], replication)

    assert await clients["b"].exists(echo_marker(replication, "test:k")) == 0


async def test_failed_key_reports_error_without_raising(
    clients: dict[str, Redis], replication: ReplicationConfig
) -> None:
    good = Mutation("test:ok", await _dump(clients["a"], "test:ok"))
    bad = Mutation("test:bad", b"not a dump payload")
    outcomes = await write_mutations(clients["b"], [bad, good], replication)

    assert isinstance(outcomes[0], Exception)
    assert outcomes[1] is None
    assert await clients["b"].get("test:ok") == b"1"


async def _dump(client: Redis, key: str) -> bytes:
    await client.set(key, "1")
    payload = await client.dump(key)
    assert payload is not None
    return payload
