---
title: Common Issues
---

## Connection Errors

Ensure your connection string is correct:

  ```python
  dsn = "postgresql://postgres:postgres@localhost:5432/postgres"
  ```

Check PostgreSQL is running and accessible:

  ```python
  import asyncpg

  dsn = '...'
  conn = await asyncpg.connect(dsn)
  await conn.close()
  ```

## Table Creation Issues


Ensure user has `CREATE TABLE` permissions or manually create tables using provided schemas.
If the table and its indexes below exist, a role that does not own them needs only:

- for a broker: `SELECT`, `INSERT`, `UPDATE` and `DELETE` on the table and `USAGE` on its id sequence;
- for a result backend: `SELECT`, `INSERT`, `UPDATE` and `DELETE` on the table.

A schedule source also needs `CREATE` on the schema, even if its table exists.

```sql
-- for broker
CREATE TABLE taskiq_messages (
    id SERIAL PRIMARY KEY,
    task_id VARCHAR NOT NULL,
    task_name VARCHAR NOT NULL,
    message TEXT NOT NULL,
    labels JSONB NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending',
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    claimed_at TIMESTAMP WITH TIME ZONE,
    attempts INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX taskiq_messages_pending_idx ON taskiq_messages (id) WHERE status = 'pending';
-- only if the broker uses processing_timeout
CREATE INDEX taskiq_messages_processing_idx ON taskiq_messages (claimed_at) WHERE status = 'processing';

-- for result backend
CREATE TABLE taskiq_results (
    task_id VARCHAR UNIQUE, -- the type must match field_for_task_id
    result BYTEA,
    progress BYTEA
);
CREATE INDEX taskiq_results_task_id_idx ON taskiq_results USING HASH (task_id);

-- for schedule source
CREATE TABLE taskiq_schedules (
    id UUID PRIMARY KEY,
    task_name VARCHAR(100) NOT NULL,
    schedule JSONB NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);
```

These are the default schemas. If you changed table names or other parameters, adjust them accordingly, including
the index names: they must start with the table name. Keep the order of columns in the results table.

## Driver Import Errors

Install the appropriate driver extra, for example:

```bash
# for asyncpg
pip install taskiq-postgres[asyncpg]
```
