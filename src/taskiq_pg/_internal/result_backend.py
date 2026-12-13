import abc
import typing as tp

from taskiq import AsyncResultBackend
from taskiq.abc.serializer import TaskiqSerializer
from taskiq.serializers import PickleSerializer

from taskiq_pg._internal.utils import DsnHelper


ReturnType = tp.TypeVar("ReturnType")


class BasePostgresResultBackend(AsyncResultBackend[ReturnType], DsnHelper, abc.ABC):
    """Base class for PostgreSQL result backends."""

    def __init__(
        self,
        dsn: tp.Callable[[], str] | str | None = "postgres://postgres:postgres@localhost:5432/postgres",
        keep_results: bool = True,
        table_name: str = "taskiq_results",
        field_for_task_id: tp.Literal["VarChar", "Text", "Uuid"] = "VarChar",
        serializer: TaskiqSerializer | None = None,
        **connect_kwargs: tp.Any,
    ) -> None:
        """
        Construct new result backend.

        Args:
            dsn: connection string to PostgreSQL, or callable returning one.
            keep_results: flag to not remove results from the database after reading.
            table_name: name of the table to store results.
            field_for_task_id: type of the field to store task_id.
            serializer: serializer class to serialize/deserialize result from task.
            connect_kwargs: additional arguments for creating connection pool.
        """
        self._dsn: tp.Final = dsn
        self.keep_results: tp.Final = keep_results
        self.table_name: tp.Final = table_name
        self.field_for_task_id: tp.Final = field_for_task_id
        self.connect_kwargs: tp.Final = connect_kwargs
        self.serializer = serializer or PickleSerializer()


SCHEMA_STATUS_QUERY = """
SELECT
    to_regclass({table}) IS NOT NULL AS has_table,
    EXISTS (
        SELECT 1 FROM pg_attribute
        WHERE attrelid = to_regclass({table}) AND attname = 'progress' AND NOT attisdropped
    ) AS has_progress_column,
    to_regclass({index}) IS NOT NULL AS has_index
"""
"""
Query that tells which parts of the results table already exist.

Result backends run DDL only for the missing parts: even with `IF NOT EXISTS`, `ALTER TABLE` waits for an ACCESS
EXCLUSIVE lock and `CREATE INDEX` for a SHARE lock on the table, and both require owning it. So startup neither
queues behind nor blocks other users of an existing table, and a role with only DML privileges can use a table that
was prepared in advance.
"""
