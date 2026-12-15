import hashlib
import re
import typing as tp


class DsnHelper:
    _sqlalchemy_dialect_suffix_re: tp.ClassVar[re.Pattern[str]] = re.compile(r"^(postgres(?:ql)?)\+[^:]+(://)")

    def _preformat_dsn(self, raw_dsn: str) -> str:
        """Method to prepare the DSN string (strips the SQLAlchemy-style driver suffix if present)."""
        return self._sqlalchemy_dialect_suffix_re.sub(r"\1\2", raw_dsn, count=1)

    @property
    def dsn(self) -> str:
        """Get the DSN string."""
        if callable(self._dsn):  # type: ignore[attr-defined]
            return self._preformat_dsn(self._dsn())  # type: ignore[attr-defined]
        return self._preformat_dsn(self._dsn)  # type: ignore[attr-defined]


def schema_lock_query(kind: tp.Literal["messages", "results"], table_name: str) -> str:
    """
    Return a query that serializes schema setup of one table.

    Run it first in the transaction that creates the table and its indexes: brokers or result backends that start at
    the same time then wait for each other instead of failing on concurrent `CREATE ... IF NOT EXISTS`. `kind` keeps
    the lock keys of messages and results tables apart.
    """
    digest = hashlib.sha256(f"taskiq_pg:{kind}:{table_name}".encode()).digest()
    return f"SELECT pg_advisory_xact_lock({int.from_bytes(digest[:8], 'big', signed=True)})"
