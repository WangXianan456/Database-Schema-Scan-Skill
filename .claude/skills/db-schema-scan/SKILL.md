---
name: db-schema-scan
description: Profile-driven PostgreSQL/MySQL schema scanner and diff skill. Generates auditable snapshot/diff/report artifacts with read-only metadata queries.
---

# DB Schema Scan Skill

## Purpose

Use one workflow to scan PostgreSQL or MySQL structures and compare with a baseline.
Only metadata is queried. No DDL/DML execution.

## Inputs

- `profile`: required profile name in `config/profiles.json`
- `config`: profile config file path
- optional `baseline`: path to baseline schema json
- optional `emit_repair_sql`: whether to produce suggestion SQL

## Execution

```bash
python -m schema_scan.cli --config config/profiles.json --profile <profile> --output-dir artifacts
```

With baseline:

```bash
python -m schema_scan.cli --config config/profiles.json --profile <profile> --baseline baseline.schema.json --emit-repair-sql --output-dir artifacts
```

## Standard Outputs

- `current.schema.json`
- `baseline.schema.json` (when baseline is provided)
- `diff.schema.json` (when baseline is provided)
- `schema_report.md`
- `run_meta.json`
- `repair.sql` (optional)

## Configuration Rules

- Put connection password into env var (`password_env`).
- Keep `schemas` explicit.
- Optional table scope:
  - `table_allowlist`: allow only listed tables
  - `table_blocklist`: exclude listed tables
- Large-scale tuning:
  - `batch_size`: tables per metadata batch
  - `max_workers`: concurrent batch workers
  - `retry_count`: query retry per stage
  - `retry_backoff_ms`: retry wait (incremental)
  - `shard_count`: hash shard split for table set
  - `shard_parallel_workers`: concurrent shard runners in one process
  - `shard_index`: run a single shard only (for external fan-out)

## Guardrails

- Read-only session is enabled in adapters.
- Logs redact password/token style fields.
- `repair.sql` is suggestion only and never executed.
