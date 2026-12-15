import typing as tp

from psqlpy import ConnectionPool
from psqlpy.exceptions import BaseConnectionError
from taskiq import TaskiqResult
from taskiq.abc.serializer import TaskiqSerializer
from taskiq.depends.progress_tracker import TaskProgress

from taskiq_pg._internal.result_backend import SCHEMA_STATUS_QUERY, BasePostgresResultBackend, ReturnType
from taskiq_pg._internal.utils import schema_lock_query
from taskiq_pg.exceptions import ResultIsMissingError
from taskiq_pg.psqlpy import queries


class PSQLPyResultBackend(BasePostgresResultBackend):
    """Result backend for TaskIQ based on PSQLPy."""

    _database_pool: ConnectionPool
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
        pool: ConnectionPool,
    ) -> None: ...

    def __init__(
        self,
        dsn: tp.Callable[[], str] | str | None = "postgres://postgres:postgres@localhost:5432/postgres",
        keep_results: bool = True,
        table_name: str = "taskiq_results",
        field_for_task_id: tp.Literal["VarChar", "Text", "Uuid"] = "VarChar",
        serializer: TaskiqSerializer | None = None,
        *,
        pool: ConnectionPool | None = None,
        **connect_kwargs: tp.Any,
    ) -> None:
        """
        Construct a new PSQLPyResultBackend.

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
        if self._owns_pool:
            self._database_pool = ConnectionPool(
                dsn=self.dsn,
                **self.connect_kwargs,
            )
        async with self._database_pool.acquire() as connection, connection.transaction() as transaction:
            await transaction.execute(schema_lock_query("results", self.table_name))
            result = await transaction.fetch(
                SCHEMA_STATUS_QUERY.format(table="$1", index="$2"),
                [self.table_name, f"{self.table_name}_task_id_idx"],
            )
            status = result.result()[0]
            if not status["has_table"]:
                await transaction.execute(
                    querystring=queries.CREATE_TABLE_QUERY.format(
                        self.table_name,
                        self.field_for_task_id,
                    ),
                )
            elif not status["has_progress_column"]:
                await transaction.execute(
                    querystring=queries.ADD_PROGRESS_COLUMN_QUERY.format(
                        self.table_name,
                    ),
                )
            if not status["has_index"]:
                await transaction.execute(
                    querystring=queries.CREATE_INDEX_QUERY.format(
                        self.table_name,
                        self.table_name,
                    ),
                )

    async def shutdown(self) -> None:
        """Close the connection pool if it was created by this result backend."""
        if self._owns_pool and getattr(self, "_database_pool", None) is not None:
            self._database_pool.close()

    async def set_result(
        self,
        task_id: str,
        result: TaskiqResult[ReturnType],
    ) -> None:
        """
        Set result to the PostgreSQL table.

        :param task_id: ID of the task.
        :param result: result of the task.
        """
        connection = await self._database_pool.connection()
        await connection.execute(
            querystring=queries.INSERT_RESULT_QUERY.format(
                self.table_name,
            ),
            parameters=[
                task_id,
                self.serializer.dumpb(result.model_dump(mode="json")),
            ],
        )

    async def is_result_ready(self, task_id: str) -> bool:
        """
        Returns whether the result is ready.

        :param task_id: ID of the task.

        :returns: True if the result is ready else False.
        """
        connection: tp.Final = await self._database_pool.connection()
        return tp.cast(
            "bool",
            await connection.fetch_val(
                querystring=queries.IS_RESULT_EXISTS_QUERY.format(
                    self.table_name,
                ),
                parameters=[task_id],
            ),
        )

    async def get_result(
        self,
        task_id: str,
        with_logs: bool = False,
    ) -> TaskiqResult[ReturnType]:
        """
        Retrieve result from the task.

        :param task_id: task's id.
        :param with_logs: if True it will download task's logs.
        :raises ResultIsMissingError: if there is no result when trying to get it.
        :return: TaskiqResult.
        """
        connection: tp.Final = await self._database_pool.connection()
        try:
            result_in_bytes: tp.Final[bytes] = await connection.fetch_val(
                querystring=queries.SELECT_RESULT_QUERY.format(
                    self.table_name,
                ),
                parameters=[task_id],
            )
        except BaseConnectionError as exc:
            msg = f"Cannot find record with task_id = {task_id} in PostgreSQL"
            raise ResultIsMissingError(msg) from exc

        if not self.keep_results:
            await connection.execute(
                querystring=queries.DELETE_RESULT_QUERY.format(
                    self.table_name,
                ),
                parameters=[task_id],
            )

        taskiq_result: tp.Final = TaskiqResult[ReturnType].model_validate(
            self.serializer.loadb(result_in_bytes),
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
        connection = await self._database_pool.connection()
        await connection.execute(
            querystring=queries.INSERT_PROGRESS_QUERY.format(
                self.table_name,
            ),
            parameters=[
                task_id,
                self.serializer.dumpb(progress.model_dump(mode="json")),
            ],
        )

    async def get_progress(
        self,
        task_id: str,
    ) -> TaskProgress[tp.Any] | None:
        """
        Gets progress.

        :param task_id: task's id.
        """
        connection: tp.Final = await self._database_pool.connection()
        try:
            progress_in_bytes = await connection.fetch_val(
                querystring=queries.SELECT_PROGRESS_QUERY.format(
                    self.table_name,
                ),
                parameters=[task_id],
            )
        except BaseConnectionError as exc:
            msg = f"Cannot find record with task_id = {task_id} in PostgreSQL"
            raise ResultIsMissingError(msg) from exc
        if progress_in_bytes is None:
            return None
        return TaskProgress[tp.Any].model_validate(
            self.serializer.loadb(progress_in_bytes),
        )
