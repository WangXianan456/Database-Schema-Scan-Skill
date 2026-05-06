# Database Schema Scan Skill

Configuration-driven PostgreSQL/MySQL schema scan and diff tool.

## What It Produces

- `current.schema.json`
- `baseline.schema.json` (copied when provided)
- `diff.schema.json` (if baseline exists)
- `schema_report.md`
- `run_meta.json`
- `repair.sql` (optional suggestion only)

## Quick Start

1. Create config from `config/profiles.example.json`.
2. Set password in env var (recommended):
   - PowerShell: `$env:PG_PASS="***"`
3. Run:

```bash
python -m schema_scan.cli --config config/profiles.json --profile pg_local --output-dir out
```

With baseline + repair suggestion:

```bash
python -m schema_scan.cli --config config/profiles.json --profile pg_local --baseline baseline.schema.json --emit-repair-sql --output-dir out
```

Override runtime tuning:

```bash
python -m schema_scan.cli --config config/profiles.json --profile pg_local --batch-size 300 --max-workers 6 --retry-count 3 --retry-backoff-ms 500 --output-dir out
```

Run with automatic shard parallelism:

```bash
python -m schema_scan.cli --config config/profiles.json --profile pg_local --shard-count 8 --shard-parallel-workers 4 --output-dir out
```

Run one shard only (for multi-process / multi-machine fan-out):

```bash
python -m schema_scan.cli --config config/profiles.json --profile pg_local --shard-count 8 --shard-index 3 --output-dir out
```

## Large-Scale Stability

- Batch metadata scan by table chunks (`batch_size`).
- Controlled parallel scan (`max_workers`).
- Hash-shard table scan (`shard_count`) with optional parallel shard execution (`shard_parallel_workers`).
- Per-stage retry with incremental backoff (`retry_count`, `retry_backoff_ms`).
- Fingerprint-first diff to skip unchanged tables quickly.
- `run_meta.json` includes `scan_stats` for observability.

## Security

- Read-only metadata queries only.
- Password supports `password_env` and never written to artifacts.
- Logging uses redaction for secret-like fields.

## Structure

- `schema_scan/core`: model normalize/diff/report
- `schema_scan/adapters`: pg/mysql metadata readers
- `schema_scan/cli.py`: orchestration
- `.claude/skills/db-schema-scan/SKILL.md`: reusable skill instructions
