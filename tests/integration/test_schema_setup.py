import asyncio
import typing as tp
import uuid

import asyncpg
import pytest

from taskiq_pg.aiopg import AiopgBroker, AiopgResultBackend
from taskiq_pg.asyncpg import AsyncpgBroker, AsyncpgResultBackend
from taskiq_pg.asyncpg.queries import CREATE_INDEX_QUERY, CREATE_TABLE_QUERY
from taskiq_pg.psqlpy import PSQLPyBroker, PSQLPyResultBackend
from taskiq_pg.psycopg import PsycopgBroker, PsycopgResultBackend


# Small pools, so that eight brokers stay well below max_connections (asyncpg opens 10 connections by default).
SMALL_POOLS: list[tp.Any] = [
    pytest.param(AsyncpgBroker, {"min_size": 1, "max_size": 2}, id="AsyncpgBroker"),
    pytest.param(PsycopgBroker, {"min_size": 1, "max_size": 2}, id="PsycopgBroker"),
    pytest.param(PSQLPyBroker, {"max_db_pool_size": 2}, id="PSQLPyBroker"),
    pytest.param(AiopgBroker, {"minsize": 1, "maxsize": 2}, id="AiopgBroker"),
]
RESULT_BACKENDS_WITH_SMALL_POOLS: list[tp.Any] = [
    pytest.param(AsyncpgResultBackend, {"min_size": 1, "max_size": 2}, id="AsyncpgResultBackend"),
    pytest.param(PsycopgResultBackend, {"min_size": 1, "max_size": 2}, id="PsycopgResultBackend"),
    pytest.param(PSQLPyResultBackend, {"max_db_pool_size": 2}, id="PSQLPyResultBackend"),
    pytest.param(AiopgResultBackend, {"minsize": 1, "maxsize": 2}, id="AiopgResultBackend"),
]
RESULT_BACKENDS = [AsyncpgResultBackend, PsycopgResultBackend, PSQLPyResultBackend, AiopgResultBackend]


@pytest.mark.integration
@pytest.mark.parametrize(("broker_class", "write_kwargs"), SMALL_POOLS)
async def test_when_many_brokers_start_at_once_on_a_new_table__then_all_of_them_start(
    pg_dsn: str,
    broker_class: type[tp.Any],
    write_kwargs: dict[str, tp.Any],
) -> None:
    """Workers of one deployment start together; concurrent schema setup must not make any of them fail."""
    # given
    names = {"table_name": f"setup_{uuid.uuid4().hex[:12]}", "channel_name": f"setup_{uuid.uuid4().hex[:12]}"}
    brokers = [broker_class(dsn=pg_dsn, write_kwargs=write_kwargs, **names) for _ in range(8)]

    # when
    results = await asyncio.gather(*(broker.startup() for broker in brokers), return_exceptions=True)

    # then
    try:
        assert [r for r in results if isinstance(r, BaseException)] == []
    finally:
        await asyncio.gather(*(broker.shutdown() for broker in brokers), return_exceptions=True)


@pytest.mark.integration
@pytest.mark.parametrize(("result_backend_class", "pool_kwargs"), RESULT_BACKENDS_WITH_SMALL_POOLS)
async def test_when_many_result_backends_start_at_once_on_a_new_table__then_all_of_them_start(
    pg_dsn: str,
    result_backend_class: type[tp.Any],
    pool_kwargs: dict[str, tp.Any],
) -> None:
    # given
    table = f"results_{uuid.uuid4().hex[:12]}"
    backends = [result_backend_class(dsn=pg_dsn, table_name=table, **pool_kwargs) for _ in range(8)]

    # when
    results = await asyncio.gather(*(backend.startup() for backend in backends), return_exceptions=True)

    # then
    try:
        assert [r for r in results if isinstance(r, BaseException)] == []
    finally:
        await asyncio.gather(*(backend.shutdown() for backend in backends), return_exceptions=True)


@pytest.mark.integration
@pytest.mark.parametrize("result_backend_class", RESULT_BACKENDS)
async def test_when_results_table_exists__then_startup_does_not_wait_for_a_transaction_that_writes_to_it(
    pg_dsn: str,
    connection: asyncpg.Connection,
    result_backend_class: type[tp.Any],
) -> None:
    """Workers that start during a rolling deploy must not queue behind (and block) result writes of running ones."""
    # given
    table = f"results_{uuid.uuid4().hex[:12]}"
    await connection.execute(CREATE_TABLE_QUERY.format(table, "VarChar"))
    await connection.execute(CREATE_INDEX_QUERY.format(table, table))
    backend = result_backend_class(dsn=pg_dsn, table_name=table)
    writer = await asyncpg.connect(dsn=pg_dsn)
    transaction = writer.transaction()
    await transaction.start()
    # holds ROW EXCLUSIVE until the end of the test, which conflicts with the locks of ALTER TABLE and CREATE INDEX
    await writer.execute(f"INSERT INTO {table} VALUES ('in-flight', NULL, NULL)")

    try:
        # when / then
        await asyncio.wait_for(backend.startup(), timeout=5)
    finally:
        await transaction.rollback()
        await writer.close()
        await backend.shutdown()


@pytest.mark.integration
@pytest.mark.parametrize("result_backend_class", RESULT_BACKENDS)
@pytest.mark.parametrize(
    ("has_progress_column", "has_index"),
    [
        pytest.param(False, True, id="without_progress_column"),
        pytest.param(True, False, id="without_index"),
    ],
)
async def test_when_results_table_lacks_a_part__then_startup_adds_it(
    pg_dsn: str,
    connection: asyncpg.Connection,
    result_backend_class: type[tp.Any],
    has_progress_column: bool,
    has_index: bool,
) -> None:
    # given
    table = f"results_{uuid.uuid4().hex[:12]}"
    progress_column = ", progress BYTEA" if has_progress_column else ""
    await connection.execute(f"CREATE TABLE {table} (task_id VARCHAR UNIQUE, result BYTEA{progress_column})")
    if has_index:
        await connection.execute(CREATE_INDEX_QUERY.format(table, table))
    backend = result_backend_class(dsn=pg_dsn, table_name=table)

    # when
    await backend.startup()
    await backend.shutdown()

    # then
    progress_type = await connection.fetchval(
        "SELECT format_type(atttypid, atttypmod) FROM pg_attribute"
        " WHERE attrelid = $1::regclass AND attname = 'progress' AND NOT attisdropped",
        table,
    )
    index_definition = await connection.fetchval(
        "SELECT indexdef FROM pg_indexes WHERE tablename = $1 AND indexname = $2",
        table,
        f"{table}_task_id_idx",
    )
    assert progress_type == "bytea"
    assert index_definition is not None
    assert "USING hash (task_id)" in index_definition
