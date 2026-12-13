import typing as tp

from aiopg import Pool, create_pool
from taskiq import TaskiqResult
from taskiq.abc.serializer import TaskiqSerializer
from taskiq.depends.progress_tracker import TaskProgress

from taskiq_pg import exceptions
from taskiq_pg._internal.result_backend import SCHEMA_STATUS_QUERY, BasePostgresResultBackend, ReturnType
from taskiq_pg._internal.utils import schema_lock_query
from taskiq_pg.aiopg import queries


class AiopgResultBackend(BasePostgresResultBackend):
    """Result backend for TaskIQ based on Aiopg."""

    _database_pool: Pool
    _owns_pool: bool

    @tp.overload
    def __init__(
        self,
        dsn: tp.Callable[[], str] | str | None = ...,
        keep_results: bool = ...,
        table_name: str = ...,
        field_for_task_id: tp.Literal["VarChar", "Text", "Uuid"] = ...,
        serializer: TaskiqSerializer | None = ...,
        *,
        pool: None = ...,
        **connect_kwargs: tp.Any,
    ) -> None: ...

    @tp.overload
    def __init__(
        self,
        dsn: tp.Callable[[], str] | str | None = ...,
        keep_results: bool = ...,
        table_name: str = ...,
        field_for_task_id: tp.Literal["VarChar", "Text", "Uuid"] = ...,
        serializer: TaskiqSerializer | None = ...,
        *,
        pool: Pool,
    ) -> None: ...

    def __init__(
        self,
        dsn: tp.Callable[[], str] | str | None = "postgres://postgres:postgres@localhost:5432/postgres",
        keep_results: bool = True,
        table_name: str = "taskiq_results",
        field_for_task_id: tp.Literal["VarChar", "Text", "Uuid"] = "VarChar",
        serializer: TaskiqSerializer | None = None,
        *,
        pool: Pool | None = None,
        **connect_kwargs: tp.Any,
    ) -> None:
        """
        Construct a new AiopgResultBackend.

        Args:
            dsn: PostgreSQL connection string or callable. Can be None if pool is provided.
            keep_results: Whether to keep results after reading.
            table_name: Table to store results in.
            field_for_task_id: Column type for task_id.
            serializer: Serializer for task results.
            pool: An existing connection pool to reuse.
            **connect_kwargs: Extra kwargs for connection pool creation.
        """
        self._owns_pool = True
        if pool is not None:
            self._owns_pool = False
            self._database_pool = pool

        super().__init__(
            dsn=dsn,
            keep_results=keep_results,
            table_name=table_name,
            field_for_task_id=field_for_task_id,
            serializer=serializer,
            **connect_kwargs,
        )

    async def startup(self) -> None:
        """
        Initialize the result backend.

        Construct new connection pool (if not provided externally) and create new table for results if not exists.
        """
        try:
            if self._owns_pool:
                self._database_pool = await create_pool(
                    self.dsn,
                    **self.connect_kwargs,
                )

            async with self._database_pool.acquire() as connection, connection.cursor() as cursor:
                # aiopg connections are always in autocommit mode, so the transaction is explicit.
                await cursor.execute("BEGIN")
                try:
                    await cursor.execute(schema_lock_query("results", self.table_name))
                    await cursor.execute(
                        SCHEMA_STATUS_QUERY.format(table="%(table)s", index="%(index)s"),
                        {"table": self.table_name, "index": f"{self.table_name}_task_id_idx"},
                    )
                    has_table, has_progress_column, has_index = await cursor.fetchone()
                    if not has_table:
                        await cursor.execute(
                            queries.CREATE_TABLE_QUERY.format(
                                self.table_name,
                                self.field_for_task_id,
                            ),
                        )
                    elif not has_progress_column:
                        await cursor.execute(
                            queries.ADD_PROGRESS_COLUMN_QUERY.format(
                                self.table_name,
                            ),
                        )
                    if not has_index:
                        await cursor.execute(
                            queries.CREATE_INDEX_QUERY.format(
                                self.table_name,
                                self.table_name,
                            ),
                        )
                except BaseException:
                    await cursor.execute("ROLLBACK")
                    raise
                await cursor.execute("COMMIT")
        except Exception as error:
            raise exceptions.DatabaseConnectionError(str(error)) from error

    async def shutdown(self) -> None:
        """Close the connection pool if created by this backend."""
        if self._owns_pool and getattr(self, "_database_pool", None) is not None:
            self._database_pool.close()

    async def set_result(
        self,
        task_id: tp.Any,
        result: TaskiqResult[ReturnType],
    ) -> None:
        """
        Set result to the PostgreSQL table.

        Args:
            task_id (Any): ID of the task.
            result (TaskiqResult[_ReturnType]):  result of the task.

        """
        dumped_result = self.serializer.dumpb(result)
        async with self._database_pool.acquire() as connection, connection.cursor() as cursor:
            await cursor.execute(
                queries.INSERT_RESULT_QUERY.format(
                    self.table_name,
                ),
                (
                    task_id,
                    dumped_result,
                    dumped_result,
                ),
            )

    async def is_result_ready(
        self,
        task_id: tp.Any,
    ) -> bool:
        """
        Return whether the result is ready.

        Args:
            task_id (Any): ID of the task.

        Returns:
            bool: True if the result is ready else False.

        """
        async with self._database_pool.acquire() as connection, connection.cursor() as cursor:
            await cursor.execute(
                queries.IS_RESULT_EXISTS_QUERY.format(
                    self.table_name,
                ),
                (task_id,),
            )
            result = await cursor.fetchone()
            return bool(result[0]) if result else False

    async def get_result(
        self,
        task_id: tp.Any,
        with_logs: bool = False,
    ) -> TaskiqResult[ReturnType]:
        """
        Retrieve result from the task.

        :param task_id: task's id.
        :param with_logs: if True it will download task's logs.
        :raises ResultIsMissingError: if there is no result when trying to get it.
        :return: TaskiqResult.
        """
        async with self._database_pool.acquire() as connection, connection.cursor() as cursor:
            await cursor.execute(
                queries.SELECT_RESULT_QUERY.format(
                    self.table_name,
                ),
                (task_id,),
            )
            result = await cursor.fetchone()

            if not result:
                msg = f"Cannot find record with task_id = {task_id} in PostgreSQL"
                raise exceptions.ResultIsMissingError(
                    msg,
                )

            result_in_bytes: bytes = result[0]

            if not self.keep_results:
                await cursor.execute(
                    queries.DELETE_RESULT_QUERY.format(
                        self.table_name,
                    ),
                    (task_id,),
                )

            taskiq_result: TaskiqResult[ReturnType] = self.serializer.loadb(
                result_in_bytes,
            )

            if not with_logs:
                taskiq_result.log = None

            return taskiq_result

    async def set_progress(
        self,
        task_id: str,
        progress: TaskProgress[tp.Any],
    ) -> None:
        """
        Saves progress.

        :param task_id: task's id.
        :param progress: progress of execution.
        """
        dumped_progress = self.serializer.dumpb(progress)
        async with self._database_pool.acquire() as connection, connection.cursor() as cursor:
            await cursor.execute(
                queries.INSERT_PROGRESS_QUERY.format(
                    self.table_name,
                ),
                (
                    task_id,
                    dumped_progress,
                    dumped_progress,
                ),
            )

    async def get_progress(
        self,
        task_id: str,
    ) -> TaskProgress[tp.Any] | None:
        """
        Gets progress.

        :param task_id: task's id.
        """
        async with self._database_pool.acquire() as connection, connection.cursor() as cursor:
            await cursor.execute(
                queries.SELECT_PROGRESS_QUERY.format(
                    self.table_name,
                ),
                (task_id,),
            )
            progress = await cursor.fetchone()
            if not progress or progress[0] is None:
                return None
            progress_in_bytes: bytes = progress[0]
            taskiq_progress: TaskProgress[tp.Any] = self.serializer.loadb(progress_in_bytes)
            return taskiq_progress
