# ADR 002 — Use Trino as query engine

**Status:** Accepted

## Decision

Use **Trino**.

## Rationale

- First-class Iceberg connector with partition pruning and time travel
- Native Superset data source
- Scales horizontally
- dbt `trino` adapter available

## Consequences

- Single-node coordinator in this deployment; add workers for production
- Cold query start (~2s) higher than DuckDB for small datasets

---

# ADR 003 — Config-driven ingestion over managed Airbyte connectors

**Status:** Accepted

## Decision

Implement a lightweight config-driven Python ingestion runner.

## Rationale

- Config YAML is version-controlled alongside code
- New API = new YAML file only
- ~300 lines of fully auditable Python
- Avoids Airbyte's heavy overhead (separate DB, Temporal, multiple containers)

## Consequences

- Pagination and auth logic maintained internally (handled generically in runner.py)
- Complex OAuth sources may still benefit from Airbyte connectors

---

# ADR 004 — Cursor-based incremental ingestion

**Status:** Accepted

## Decision

Store last cursor in MinIO JSON object; use dbt `is_incremental()` in Silver/Gold.

## Rationale

- Avoids full API re-fetch on every run
- Reduces rate-limit risk
- dbt incremental models are idempotent

## Consequences

- Cursor must be manually reset for full historical backfills
- Late-arriving data within the cursor window may be missed