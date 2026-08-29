# PostgreSQL ODS Sync

This Ray Data job publishes PostgreSQL tables as a daily ClickHouse ODS
snapshot. It is launched by `RayOdsSyncComponent` and is not scheduled
directly.

The component keeps credentials out of YAML. PostgreSQL DSNs and ClickHouse
credentials are read from private environment files on the Ray head. The Ray
image must include `psycopg[binary]`, `ray[data]`, `pyarrow`, and
`clickhouse-connect`.

Each source table is loaded into a staging Distributed table. PostgreSQL
primary keys form the ClickHouse order key. After row-count validation, local
target and staging tables are exchanged on the cluster. The published snapshot
therefore changes atomically, reruns are idempotent, and source deletes are
reflected without ever modifying PostgreSQL.
