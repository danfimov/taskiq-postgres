import asyncio
import typing as tp
import uuid

import asyncpg
import pytest

from tests.integration.test_listener_reconnect import listen_backends

from taskiq_pg.aiopg import AiopgBroker
from taskiq_pg.asyncpg import AsyncpgBroker
from taskiq_pg.psqlpy import PSQLPyBroker
from taskiq_pg.psycopg import PsycopgBroker


BROKERS: list[tp.Any] = [AsyncpgBroker, AiopgBroker, PSQLPyBroker, PsycopgBroker]

# The method that opens the LISTEN connection, per driver.
CONNECTOR: dict[tp.Any, str] = {
    AsyncpgBroker: "_connect_listener",
    AiopgBroker: "_connect_listener",
    PSQLPyBroker: "_start_listener",
    PsycopgBroker: "_connect_listener",
}


@pytest.mark.integration
@pytest.mark.parametrize("broker_class", BROKERS)
async def test_when_listen_is_called_after_shutdown__then_no_connection_is_opened(
    pg_dsn: str,
    connection: asyncpg.Connection,
    broker_class: type[tp.Any],
) -> None:
    """listen() must refuse to open a LISTEN connection once shutdown() has run."""
    # given
    channel = f"race_{uuid.uuid4().hex}"
    broker = broker_class(dsn=pg_dsn, channel_name=channel, table_name=channel)
    await broker.startup()
    await broker.shutdown()

    # when / then: refused (ValueError from the write-pool guard, RuntimeError from
    # _ensure_listener), and no LISTEN connection is opened either way
    with pytest.raises((RuntimeError, ValueError)):
        await anext(broker.listen())
    assert not await listen_backends(connection, channel)


@pytest.mark.integration
@pytest.mark.parametrize("broker_class", BROKERS)
async def test_when_shutdown_races_listen__then_the_listener_is_closed(
    pg_dsn: str,
    connection: asyncpg.Connection,
    broker_class: type[tp.Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """shutdown() waits for an in-flight _ensure_listener() and closes what it opened."""
    # given
    channel = f"race_{uuid.uuid4().hex}"
    broker = broker_class(dsn=pg_dsn, channel_name=channel, table_name=channel, poll_interval=0.1)
    await broker.startup()
    method = CONNECTOR[broker_class]
    original = getattr(broker, method)
    connecting = asyncio.Event()
    release = asyncio.Event()

    async def hanging(*args: tp.Any, **kwargs: tp.Any) -> tp.Any:
        """Hang like a connection attempt, then do the real one."""
        connecting.set()
        await release.wait()
        return await original(*args, **kwargs)

    monkeypatch.setattr(broker, method, hanging)
    listener = broker.listen()
    consume = asyncio.create_task(anext(listener))
    await asyncio.wait_for(connecting.wait(), timeout=5)

    # when: shutdown starts while _ensure_listener() holds the lock
    shutdown = asyncio.create_task(broker.shutdown())
    await asyncio.sleep(0.2)
    assert not shutdown.done(), "shutdown() must wait for the in-flight listener setup"

    # then: once the connection lands, shutdown closes it instead of leaking it
    release.set()
    await asyncio.wait_for(shutdown, timeout=5)
    consume.cancel()
    await asyncio.gather(consume, return_exceptions=True)
    assert not await listen_backends(connection, channel)
