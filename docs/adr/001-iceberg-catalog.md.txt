# ADR 001 — Use Project Nessie as Iceberg catalog

**Date:** 2024-01-01
**Status:** Accepted

## Context

Apache Iceberg requires a catalog to store table metadata. Options include Hive Metastore,
AWS Glue, Iceberg REST Catalog, and Project Nessie.

## Decision

Use **Project Nessie**.

## Rationale

- Implements the Iceberg REST Catalog spec (standard, swappable)
- Git-like branching — dev/prod isolation without data copies
- Single lightweight container
- No cloud dependency
- Native time travel via Iceberg snapshots

## Consequences

- In-memory store resets on restart in dev; use RocksDB backend for production
  (`NESSIE_VERSION_STORE_TYPE=ROCKSDB`)
- Trino Iceberg connector works natively with the Nessie REST endpoint