import asyncio
import uuid

import asyncpg
import pytest
from taskiq import BrokerMessage

from tests.integration.test_listener_reconnect import listen_backends, wait_for_new_listen_backend

from taskiq_pg.aiopg import AiopgBroker
from taskiq_pg.asyncpg import AsyncpgBroker
from taskiq_pg.psqlpy import PSQLPyBroker
from taskiq_pg.psycopg import PsycopgBroker


BROKERS: list[type[AiopgBroker | AsyncpgBroker | PSQLPyBroker | PsycopgBroker]] = [
    AsyncpgBroker,
    AiopgBroker,
    PSQLPyBroker,
    PsycopgBroker,
]
# psycopg reads notifications directly from the connection, so two listen() calls on one
# broker would iterate it concurrently; the shared-connection check applies to queued brokers.
BROKERS_WITH_QUEUE: list[type[AiopgBroker | AsyncpgBroker | PSQLPyBroker]] = [AsyncpgBroker, AiopgBroker, PSQLPyBroker]


@pytest.mark.integration
@pytest.mark.parametrize("broker_class", BROKERS)
async def test_when_only_messages_were_produced__then_no_listen_connection_is_opened(
    pg_dsn: str,
    connection: asyncpg.Connection,
    broker_class: type[AiopgBroker | AsyncpgBroker | PSQLPyBroker | PsycopgBroker],
) -> None:
    """A producer-only process (the scheduler) must not hold a LISTEN connection or receive notifications."""
    # given
    channel = f"lazy_{uuid.uuid4().hex}"
    broker = broker_class(dsn=pg_dsn, channel_name=channel, table_name=channel)
    await broker.startup()
    try:
        # when: messages are kicked, like the scheduler kicks scheduled tasks
        for _ in range(5):
            await broker.kick(
                BrokerMessage(
                    task_id=uuid.uuid4().hex,
                    task_name="example:scheduled",
                    message=b'{"scheduled":true}',
                    labels={},
                ),
            )

        # then: no LISTEN backend was opened for the channel
        assert not await listen_backends(connection, channel)

        # and no notification accumulated in the queue, since nothing was ever subscribed
        queue = getattr(broker, "_queue", None)  # noqa: SLF001 - psycopg has no queue
        if queue is not None:
            assert queue.empty()
    finally:
        await broker.shutdown()


@pytest.mark.integration
@pytest.mark.parametrize("broker_class", BROKERS)
async def test_when_listen_was_called__then_the_listen_connection_is_opened(
    pg_dsn: str,
    connection: asyncpg.Connection,
    broker_class: type[AiopgBroker | AsyncpgBroker | PSQLPyBroker | PsycopgBroker],
) -> None:
    """listen() opens the connection that startup() used to open eagerly, and messages flow through it."""
    # given
    channel = f"lazy_{uuid.uuid4().hex}"
    broker = broker_class(dsn=pg_dsn, channel_name=channel, table_name=channel)
    await broker.startup()
    listener = broker.listen()
    consume = asyncio.create_task(anext(listener))
    try:
        # when
        await wait_for_new_listen_backend(connection, channel, set())

        # then
        assert getattr(broker, "_read_conn", None) is not None or getattr(broker, "_listener", None) is not None  # noqa: SLF001
        assert getattr(broker, "_listener_task", None) is not None or getattr(broker, "_listener_started", False)  # noqa: SLF001
        message = BrokerMessage(
            task_id=uuid.uuid4().hex,
            task_name="example:lazy",
            message=b'{"lazy":true}',
            labels={},
        )
        await broker.kick(message)
        received = await asyncio.wait_for(consume, timeout=5)
        assert received.data == message.message
    finally:
        consume.cancel()
        await asyncio.gather(consume, return_exceptions=True)
        await listener.aclose()
        await broker.shutdown()


@pytest.mark.integration
@pytest.mark.parametrize("broker_class", BROKERS_WITH_QUEUE)
async def test_when_listen_is_called_twice__then_a_single_connection_is_opened(
    pg_dsn: str,
    connection: asyncpg.Connection,
    broker_class: type[AiopgBroker | AsyncpgBroker | PSQLPyBroker],
) -> None:
    """Concurrent listen() calls share one LISTEN connection instead of racing to open their own."""
    # given
    channel = f"lazy_{uuid.uuid4().hex}"
    broker = broker_class(dsn=pg_dsn, channel_name=channel, table_name=channel)
    await broker.startup()
    first = asyncio.create_task(anext(broker.listen()))
    second = asyncio.create_task(anext(broker.listen()))
    try:
        await wait_for_new_listen_backend(connection, channel, set())

        # when / then: both consumers run against the one connection opened by the first caller
        assert getattr(broker, "_read_conn", None) is not None or getattr(broker, "_listener", None) is not None  # noqa: SLF001
        assert len(await listen_backends(connection, channel)) == 1

        message = BrokerMessage(
            task_id=uuid.uuid4().hex,
            task_name="example:shared_listener",
            message=b'{"shared":true}',
            labels={},
        )
        await broker.kick(message)
        done, _ = await asyncio.wait({first, second}, timeout=5, return_when=asyncio.FIRST_COMPLETED)
        assert len(done) == 1
    finally:
        first.cancel()
        second.cancel()
        await asyncio.gather(first, second, return_exceptions=True)
        await broker.shutdown()
