import asyncio
import json
import logging
import typing as tp
from collections.abc import AsyncGenerator, Callable

import aiopg
from taskiq import AckableMessage, AsyncResultBackend, BrokerMessage

from taskiq_pg._internal.broker import (
    LISTEN_KEEPALIVE_QUERY,
    POLL_NOW,
    SCHEMA_STATUS_QUERY,
    BasePostgresBroker,
)
from taskiq_pg._internal.retry import retry_delays
from taskiq_pg._internal.tasks import cancel_and_wait, run_until_first_done
from taskiq_pg._internal.utils import schema_lock_query
from taskiq_pg.aiopg.queries import (
    ADD_DELIVERY_COLUMNS_QUERY,
    CLAIM_MESSAGE_QUERY,
    CLAIM_NEXT_READY_MESSAGE_QUERY,
    CREATE_MESSAGE_TABLE_QUERY,
    CREATE_PENDING_INDEX_QUERY,
    CREATE_PROCESSING_INDEX_QUERY,
    DELETE_MESSAGE_QUERY,
    FAIL_EXHAUSTED_MESSAGES_QUERY,
    INSERT_MESSAGE_QUERY,
    RELEASE_STALE_MESSAGES_QUERY,
)


logger = logging.getLogger("taskiq.aiopg_broker")

_T = tp.TypeVar("_T")


class AiopgBroker(BasePostgresBroker):
    """Broker that uses aiopg as driver and PostgreSQL with LISTEN/NOTIFY mechanism."""

    _read_conn: aiopg.Connection | None = None
    _write_pool: aiopg.Pool | None = None
    _owns_write_pool: bool
    _owns_read_conn: bool
    _listener_task: asyncio.Task[None] | None = None
    _listener_lock: asyncio.Lock
    _shutting_down: bool = False
    _notify_tasks: set[asyncio.Task[None]]

    @tp.overload
    def __init__(
        self,
        dsn: str | Callable[[], str] = ...,
        result_backend: AsyncResultBackend[_T] | None = ...,
        task_id_generator: Callable[[], str] | None = ...,
        channel_name: str = ...,
        table_name: str = ...,
        max_retry_attempts: int = ...,
        read_kwargs: dict[str, tp.Any] | None = ...,
        write_kwargs: dict[str, tp.Any] | None = ...,
        *,
        write_pool: None = ...,
        read_connection: None = ...,
        listen_keepalive_interval: float | None = ...,
        listen_keepalive_timeout: float = ...,
        poll_interval: float = ...,
        processing_timeout: float | None = ...,
    ) -> None: ...

    @tp.overload
    def __init__(
        self,
        dsn: str | Callable[[], str] = ...,
        result_backend: AsyncResultBackend[_T] | None = ...,
        task_id_generator: Callable[[], str] | None = ...,
        channel_name: str = ...,
        table_name: str = ...,
        max_retry_attempts: int = ...,
        read_kwargs: dict[str, tp.Any] | None = ...,
        write_kwargs: dict[str, tp.Any] | None = ...,
        *,
        write_pool: aiopg.Pool,
        read_connection: None = ...,
        listen_keepalive_interval: float | None = ...,
        listen_keepalive_timeout: float = ...,
        poll_interval: float = ...,
        processing_timeout: float | None = ...,
    ) -> None: ...

    @tp.overload
    def __init__(
        self,
        dsn: str | Callable[[], str] = ...,
        result_backend: AsyncResultBackend[_T] | None = ...,
        task_id_generator: Callable[[], str] | None = ...,
        channel_name: str = ...,
        table_name: str = ...,
        max_retry_attempts: int = ...,
        read_kwargs: dict[str, tp.Any] | None = ...,
        write_kwargs: dict[str, tp.Any] | None = ...,
        *,
        write_pool: None = ...,
        read_connection: aiopg.Connection,
        listen_keepalive_interval: float | None = ...,
        listen_keepalive_timeout: float = ...,
        poll_interval: float = ...,
        processing_timeout: float | None = ...,
    ) -> None: ...

    @tp.overload
    def __init__(
        self,
        dsn: str | Callable[[], str] = ...,
        result_backend: AsyncResultBackend[_T] | None = ...,
        task_id_generator: Callable[[], str] | None = ...,
        channel_name: str = ...,
        table_name: str = ...,
        max_retry_attempts: int = ...,
        read_kwargs: dict[str, tp.Any] | None = ...,
        write_kwargs: dict[str, tp.Any] | None = ...,
        *,
        write_pool: aiopg.Pool,
        read_connection: aiopg.Connection,
        listen_keepalive_interval: float | None = ...,
        listen_keepalive_timeout: float = ...,
        poll_interval: float = ...,
        processing_timeout: float | None = ...,
    ) -> None: ...

    def __init__(  # noqa: PLR0913
        self,
        dsn: str | Callable[[], str] = "postgresql://postgres:postgres@localhost:5432/postgres",
        result_backend: AsyncResultBackend[_T] | None = None,
        task_id_generator: Callable[[], str] | None = None,
        channel_name: str = "taskiq",
        table_name: str = "taskiq_messages",
        max_retry_attempts: int = 5,
        read_kwargs: dict[str, tp.Any] | None = None,
        write_kwargs: dict[str, tp.Any] | None = None,
        *,
        write_pool: aiopg.Pool | None = None,
        read_connection: aiopg.Connection | None = None,
        listen_keepalive_interval: float | None = 30.0,
        listen_keepalive_timeout: float = 5.0,
        poll_interval: float = 5.0,
        processing_timeout: float | None = None,
    ) -> None:
        """
        Construct a new AiopgBroker.

        Args:
            dsn: PostgreSQL connection string or a callable returning one.
            result_backend: Custom result backend.
            task_id_generator: Custom task_id generator.
            channel_name: Name of the LISTEN/NOTIFY channel.
            table_name: Name of the table used to store messages.
            max_retry_attempts: Maximum number of message processing attempts.
            read_kwargs: Extra kwargs forwarded to `aiopg.connect()`.
            write_kwargs: Extra kwargs forwarded to `aiopg.create_pool()`.
            write_pool: An existing connection pool to reuse for writes.
            read_connection: An existing connection to reuse for LISTEN, subscribed on the first
                listen() call. Its lifecycle, including reconnection, remains the caller's responsibility.
            listen_keepalive_interval: How often, in seconds, to check the broker-owned LISTEN connection
                with a query; None disables the check.
            listen_keepalive_timeout: How long, in seconds, to wait for the check before reconnecting.
            poll_interval: How often, in seconds, to look for pending messages whose NOTIFY was missed.
            processing_timeout: Seconds after which an unacknowledged claimed message is delivered again
                (at-least-once delivery); None keeps at-most-once delivery.
        """
        super().__init__(
            dsn=dsn,
            result_backend=result_backend,
            task_id_generator=task_id_generator,
            channel_name=channel_name,
            table_name=table_name,
            max_retry_attempts=max_retry_attempts,
            read_kwargs=read_kwargs,
            write_kwargs=write_kwargs,
            listen_keepalive_interval=listen_keepalive_interval,
            listen_keepalive_timeout=listen_keepalive_timeout,
            poll_interval=poll_interval,
            processing_timeout=processing_timeout,
        )

        self._owns_write_pool = True
        if write_pool is not None:
            self._write_pool = write_pool
            self._owns_write_pool = False

        self._owns_read_conn = True
        if read_connection is not None:
            self._read_conn = read_connection
            self._owns_read_conn = False

        self._listener_lock = asyncio.Lock()
        self._notify_tasks = set()

    async def startup(self) -> None:
        """
        Initialize the broker.

        The LISTEN connection is not opened here: it is set up on the first listen() call instead,
        so a process that only produces messages (the scheduler) neither holds the connection
        nor receives notifications into the queue.
        """
        await super().startup()
        self._shutting_down = False
        self._queue = asyncio.Queue()
        if self._write_pool is None:
            self._write_pool = await aiopg.create_pool(self.dsn, **self.write_kwargs)
        async with self._write_pool.acquire() as conn, conn.cursor() as cursor:
            # aiopg connections are always in autocommit mode, so the transaction is explicit.
            await cursor.execute("BEGIN")
            try:
                await cursor.execute(schema_lock_query("messages", self.table_name))
                await cursor.execute(
                    SCHEMA_STATUS_QUERY.format(
                        table="%(table)s",
                        pending_index="%(pending_index)s",
                        processing_index="%(processing_index)s",
                    ),
                    {
                        "table": self.table_name,
                        "pending_index": f"{self.table_name}_pending_idx",
                        "processing_index": f"{self.table_name}_processing_idx",
                    },
                )
                has_table, has_delivery_columns, has_pending_index, has_processing_index = await cursor.fetchone()
                if not has_table:
                    await cursor.execute(CREATE_MESSAGE_TABLE_QUERY.format(self.table_name))
                if not has_delivery_columns:
                    await cursor.execute(ADD_DELIVERY_COLUMNS_QUERY.format(table=self.table_name))
                if not has_pending_index:
                    await cursor.execute(
                        CREATE_PENDING_INDEX_QUERY.format(
                            index=f"{self.table_name}_pending_idx",
                            table=self.table_name,
                        ),
                    )
                if self.processing_timeout is not None and not has_processing_index:
                    await cursor.execute(
                        CREATE_PROCESSING_INDEX_QUERY.format(
                            index=f"{self.table_name}_processing_idx",
                            table=self.table_name,
                        ),
                    )
            except BaseException:
                await cursor.execute("ROLLBACK")
                raise
            await cursor.execute("COMMIT")

    async def shutdown(self) -> None:
        """Close all connections on shutdown."""
        async with self._listener_lock:
            # Wait for an in-flight _ensure_listener() and bar any new one, so a
            # connection it opens is closed below instead of leaking past shutdown.
            self._shutting_down = True
        was_listening = self._listener_task is not None
        if self._listener_task is not None:
            await cancel_and_wait(self._listener_task)
            self._listener_task = None
        for task in list(self._notify_tasks):
            await cancel_and_wait(task)
        await super().shutdown()
        if self._read_conn is not None:
            if self._owns_read_conn:
                await self._read_conn.close()
                self._read_conn = None
            elif was_listening and not self._read_conn.closed:
                await self._execute(self._read_conn, f"UNLISTEN {self.channel_name}")
        if self._write_pool is not None and self._owns_write_pool:
            self._write_pool.close()
            await self._write_pool.wait_closed()
            self._write_pool = None

    async def _ensure_listener(self) -> None:
        """
        Open the LISTEN connection on the first listen() call and keep it restored afterwards.

        Processes that never consume messages (the scheduler) never call listen(), so they
        neither open the connection nor receive notifications.
        """
        async with self._listener_lock:
            if self._shutting_down:
                msg = "Broker is shutting down"
                raise RuntimeError(msg)
            if self._listener_task is not None:
                return
            if self._owns_read_conn:
                self._read_conn = await self._connect_listener()
            elif self._read_conn is not None:
                await self._execute(self._read_conn, f"LISTEN {self.channel_name}")
            self._listener_task = asyncio.create_task(self._consume_notifications())

    @staticmethod
    async def _execute(conn: aiopg.Connection, query: str) -> None:
        async with conn.cursor() as cursor:
            await cursor.execute(query)

    async def _connect_listener(self) -> aiopg.Connection:
        """Open a broker-owned connection and LISTEN on the channel."""
        conn = await aiopg.connect(self.dsn, **self.read_kwargs)
        try:
            await self._execute(conn, f"LISTEN {self.channel_name}")
        except BaseException:
            await conn.close()
            raise
        return conn

    async def _consume_notifications(self) -> None:
        """Move notifications into the queue and restore LISTEN after connection loss."""
        while self._read_conn is not None:
            conn = self._read_conn
            try:
                if self.listen_keepalive_interval is None or not self._owns_read_conn:
                    await self._move_notifications(conn)
                else:
                    await run_until_first_done(self._move_notifications(conn), self._keepalive())
            except Exception:
                if not self._owns_read_conn:
                    logger.warning(
                        "Supplied LISTEN connection on channel %s was closed; the broker does not restore it, "
                        "no messages will be received until the caller reconnects",
                        self.channel_name,
                    )
                    return
                logger.warning("LISTEN connection lost on channel %s; reconnecting", self.channel_name, exc_info=True)
            await conn.close()
            self._read_conn = await self._restore_listener()
            if self._queue is not None:  # notifications sent while reconnecting were missed
                self._queue.put_nowait(POLL_NOW)

    async def _move_notifications(self, conn: aiopg.Connection) -> None:
        """Move notifications into the queue until the connection is lost."""
        while True:
            notify = await conn.notifies.get()
            logger.debug("Received notification on channel %s: %s", notify.channel, notify.payload)
            if self._queue is not None:
                self._queue.put_nowait(notify.payload)

    async def _keepalive(self) -> None:
        """Run the keepalive query every interval; raise when it does not answer in time."""
        interval = self.listen_keepalive_interval
        if interval is None:
            return
        while True:
            await asyncio.sleep(interval)
            try:
                await asyncio.wait_for(self._keepalive_query(), self.listen_keepalive_timeout)
            except TimeoutError as exc:
                msg = "LISTEN connection did not answer a keepalive query"
                raise ConnectionError(msg) from exc

    async def _keepalive_query(self) -> None:
        """Run a trivial query on the LISTEN connection."""
        if self._read_conn is not None:
            await self._execute(self._read_conn, LISTEN_KEEPALIVE_QUERY)

    async def _restore_listener(self) -> aiopg.Connection:
        """Open a new LISTEN connection, retrying with randomized delays of up to 30 seconds."""
        delays = retry_delays()
        while True:
            try:
                conn = await self._connect_listener()
            except Exception:  # noqa: PERF203
                delay = next(delays)
                logger.warning("LISTEN reconnect failed; retrying in %.1f seconds", delay, exc_info=True)
                await asyncio.sleep(delay)
            else:
                logger.info("LISTEN connection restored on channel %s", self.channel_name)
                return conn

    async def kick(self, message: BrokerMessage) -> None:
        """
        Send message to the channel.

        Inserts the message into the database and sends a NOTIFY.

        :param message: Message to send.
        """
        if self._write_pool is None:
            msg = "Please run startup before kicking."
            raise ValueError(msg)

        # Parse the delay before inserting, so a malformed label does not leave a message behind.
        delay_value = message.labels.get("delay")
        delay_seconds = None if delay_value is None else int(delay_value)

        async with self._write_pool.acquire() as conn, conn.cursor() as cursor:
            await cursor.execute(
                INSERT_MESSAGE_QUERY.format(self.table_name),
                (message.task_id, message.task_name, message.message.decode(), json.dumps(message.labels)),
            )
            row = await cursor.fetchone()
            if row is None:
                msg = "failed to insert message"
                raise RuntimeError(msg)
            message_id = int(row[0])

            if delay_seconds is None:
                # Send a NOTIFY with the message ID as payload
                await cursor.execute(f"NOTIFY {self.channel_name}, %s", (str(message_id),))
                return

        task = asyncio.create_task(self._schedule_notification(message_id, delay_seconds))
        self._notify_tasks.add(task)
        task.add_done_callback(self._notify_tasks.discard)

    async def _schedule_notification(self, message_id: int, delay_seconds: int) -> None:
        """Send a notification after a delay."""
        await asyncio.sleep(delay_seconds)
        if self._write_pool is None:
            return
        async with self._write_pool.acquire() as conn, conn.cursor() as cursor:
            await cursor.execute(f"NOTIFY {self.channel_name}, %s", (str(message_id),))

    async def listen(self) -> AsyncGenerator[AckableMessage, None]:
        """
        Listen to the channel.

        Yields messages as they are received. The LISTEN connection is opened on the first call,
        not in startup(), so processes that only produce messages do not open it.

        :yields: AckableMessage instances.
        """
        if self._write_pool is None:
            msg = "Call startup before starting listening."
            raise ValueError(msg)
        if self._queue is None:
            msg = "Startup did not initialize the queue."
            raise ValueError(msg)

        await self._ensure_listener()
        queue = self._queue
        loop = asyncio.get_running_loop()
        next_poll = loop.time()  # poll right away: messages may have been kicked while nobody listened
        while True:
            try:
                if loop.time() >= next_poll:
                    next_poll = loop.time() + self.poll_interval
                    await self._release_stale_messages()
                    while (
                        claimed := await self._claim(CLAIM_NEXT_READY_MESSAGE_QUERY.format(table=self.table_name))
                    ) is not None:
                        yield self._ackable(claimed)
                    continue
                try:
                    payload = await asyncio.wait_for(queue.get(), next_poll - loop.time())
                except TimeoutError:
                    continue
                if payload == POLL_NOW:
                    next_poll = loop.time()
                    continue
                claimed = await self._claim(CLAIM_MESSAGE_QUERY.format(self.table_name), (int(payload),))
                if claimed is not None:
                    yield self._ackable(claimed)
            except Exception:
                logger.exception("Error processing message")
                continue

    async def _claim(self, query: str, params: tuple[tp.Any, ...] = ()) -> tuple[tp.Any, ...] | None:
        """Run a claim query and return the claimed (id, message) row, if any."""
        if self._write_pool is None:
            msg = "Call startup before starting listening."
            raise ValueError(msg)
        async with self._write_pool.acquire() as conn, conn.cursor() as cursor:
            await cursor.execute(query, params)
            return tp.cast("tuple[tp.Any, ...] | None", await cursor.fetchone())

    async def _release_stale_messages(self) -> None:
        """
        With processing_timeout set, return messages claimed too long ago to the queue.

        A message whose attempts are exhausted is marked as failed instead.
        """
        if self.processing_timeout is None or self._write_pool is None:
            return
        params = (self.processing_timeout, self.max_retry_attempts)
        async with self._write_pool.acquire() as conn, conn.cursor() as cursor:
            await cursor.execute(RELEASE_STALE_MESSAGES_QUERY.format(table=self.table_name), params)
            await cursor.execute(FAIL_EXHAUSTED_MESSAGES_QUERY.format(table=self.table_name), params)
            failed = await cursor.fetchall()
        for message_id, task_id, task_name, attempts in failed:
            logger.warning(
                "Message %s (task %s, %s) was not acknowledged after %s attempts; marked as failed",
                message_id,
                task_id,
                task_name,
                attempts,
            )

    def _ackable(self, claimed: tuple[tp.Any, ...]) -> AckableMessage:
        """Wrap a claimed message; acknowledging it deletes the row."""
        message_id = int(claimed[0])
        message_str = claimed[1]
        attempts = int(claimed[2])
        if not isinstance(message_str, str):
            msg = "message is not a string"
            raise TypeError(msg)

        async def ack() -> None:
            if self._write_pool is None:
                msg = "Call startup before starting listening."
                raise ValueError(msg)
            async with self._write_pool.acquire() as conn, conn.cursor() as cursor:
                await cursor.execute(DELETE_MESSAGE_QUERY.format(self.table_name), (message_id, attempts))

        return AckableMessage(data=message_str.encode(), ack=ack)
