import argparse
import hashlib
import logging
import os
import traceback
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import replace
from datetime import datetime

from schema_scan.adapters.mysql import MysqlAdapter
from schema_scan.adapters.postgres import PostgresAdapter
from schema_scan.config import load_profiles
from schema_scan.core.diff import diff_snapshots
from schema_scan.core.models import SchemaDef, SchemaSnapshot
from schema_scan.core.repair import generate_repair_sql
from schema_scan.core.report import build_schema_report
from schema_scan.core.serialization import snapshot_from_dict, snapshot_to_dict
from schema_scan.io_utils import copy_file, ensure_dir, read_json, write_json, write_text
from schema_scan.logging_utils import setup_logging

logger = logging.getLogger(__name__)
APP_VERSION = "1.1.0"


def _pick_adapter(profile):
    if profile.db_type in ("postgres", "postgresql", "pg"):
        return PostgresAdapter(profile)
    if profile.db_type in ("mysql",):
        return MysqlAdapter(profile)
    raise ValueError("Unsupported db_type: %s" % profile.db_type)


def _build_output_dir(base_output_dir, profile_name):
    ts = datetime.utcnow().strftime("%Y%m%dT%H%M%SZ")
    return os.path.join(base_output_dir, "%s_%s" % (profile_name, ts))


def _stable_shard_index(table_full_name: str, shard_count: int) -> int:
    digest = hashlib.sha1(table_full_name.encode("utf-8")).hexdigest()
    return int(digest[:12], 16) % shard_count


def _merge_snapshots(snapshots):
    if not snapshots:
        raise ValueError("No snapshots to merge")
    merged = SchemaSnapshot(db_type=snapshots[0].db_type, database=snapshots[0].database)
    for snapshot in snapshots:
        for schema_name, schema in snapshot.schemas.items():
            merged_schema = merged.schemas.get(schema_name)
            if not merged_schema:
                merged_schema = SchemaDef(name=schema_name)
                merged.schemas[schema_name] = merged_schema
            for table_name, table in schema.tables.items():
                if table_name in merged_schema.tables:
                    raise ValueError("Duplicate table found while merging snapshots: %s.%s" % (schema_name, table_name))
                merged_schema.tables[table_name] = table
    return merged


def _empty_snapshot(profile):
    return SchemaSnapshot(db_type=profile.db_type, database=profile.database)


def _scan_single_shard(base_profile, shard_index, shard_count, shard_tables, per_shard_workers):
    if not shard_tables:
        return {
            "snapshot": _empty_snapshot(base_profile),
            "stats": {
                "db_type": base_profile.db_type,
                "tables_selected": 0,
                "batches": 0,
                "batch_size": base_profile.batch_size,
                "max_workers": per_shard_workers,
                "retries_used": 0,
                "shard_index": shard_index,
                "shard_count": shard_count,
            },
        }
    shard_profile = replace(
        base_profile,
        max_workers=per_shard_workers,
        runtime_table_subset=list(shard_tables),
    )
    adapter = _pick_adapter(shard_profile)
    snapshot = adapter.scan()
    stats = dict(getattr(adapter, "last_scan_stats", {}))
    stats["shard_index"] = shard_index
    stats["shard_count"] = shard_count
    stats["shard_tables"] = len(shard_tables)
    return {"snapshot": snapshot, "stats": stats}


def _scan_with_sharding(profile, shard_count, shard_index, shard_parallel_workers):
    adapter = _pick_adapter(profile)
    if shard_count <= 1:
        snapshot = adapter.scan()
        return snapshot, {"mode": "single"}, [dict(getattr(adapter, "last_scan_stats", {}))]

    tables = adapter.list_tables()
    table_names = ["%s.%s" % (schema_name, table_name) for schema_name, table_name in tables]
    shard_map = {i: [] for i in range(shard_count)}
    for full_name in table_names:
        idx = _stable_shard_index(full_name, shard_count)
        shard_map[idx].append(full_name)

    if shard_index is not None:
        if shard_index < 0 or shard_index >= shard_count:
            raise ValueError("shard_index out of range. expected 0..%s" % (shard_count - 1))
        target_shards = [shard_index]
    else:
        target_shards = list(range(shard_count))

    for idx in target_shards:
        shard_map[idx].sort()

    parallel_workers = shard_parallel_workers if shard_parallel_workers > 0 else min(4, len(target_shards))
    parallel_workers = max(1, min(parallel_workers, len(target_shards)))
    if parallel_workers > 1 and profile.max_workers > 1:
        per_shard_workers = max(1, profile.max_workers // parallel_workers)
    else:
        per_shard_workers = profile.max_workers

    shard_results = []
    if parallel_workers == 1:
        for idx in target_shards:
            shard_results.append(
                _scan_single_shard(
                    base_profile=profile,
                    shard_index=idx,
                    shard_count=shard_count,
                    shard_tables=shard_map[idx],
                    per_shard_workers=per_shard_workers,
                )
            )
    else:
        with ThreadPoolExecutor(max_workers=parallel_workers) as executor:
            futures = []
            for idx in target_shards:
                futures.append(
                    executor.submit(
                        _scan_single_shard,
                        profile,
                        idx,
                        shard_count,
                        shard_map[idx],
                        per_shard_workers,
                    )
                )
            for future in as_completed(futures):
                shard_results.append(future.result())

    merged_snapshot = _merge_snapshots([x["snapshot"] for x in shard_results])
    shard_plan = {
        "mode": "sharded",
        "shard_count": shard_count,
        "target_shards": target_shards,
        "shard_parallel_workers": parallel_workers,
        "per_shard_workers": per_shard_workers,
        "tables_total": len(table_names),
        "tables_per_shard": {str(idx): len(shard_map[idx]) for idx in target_shards},
    }
    scan_stats = [x["stats"] for x in shard_results]
    return merged_snapshot, shard_plan, scan_stats


def parse_args():
    parser = argparse.ArgumentParser(description="Schema scan and diff for PostgreSQL/MySQL")
    parser.add_argument("--config", required=True, help="Path to profiles config json")
    parser.add_argument("--profile", required=True, help="Profile name")
    parser.add_argument("--baseline", help="Baseline schema json path")
    parser.add_argument("--output-dir", default="artifacts", help="Base output directory")
    parser.add_argument("--emit-repair-sql", action="store_true", help="Generate repair.sql suggestion")
    parser.add_argument("--batch-size", type=int, help="Override profile batch_size")
    parser.add_argument("--max-workers", type=int, help="Override profile max_workers")
    parser.add_argument("--retry-count", type=int, help="Override profile retry_count")
    parser.add_argument("--retry-backoff-ms", type=int, help="Override profile retry_backoff_ms")
    parser.add_argument("--shard-count", type=int, help="Total hash shards")
    parser.add_argument("--shard-index", type=int, help="Run single shard index (0-based)")
    parser.add_argument("--shard-parallel-workers", type=int, help="Parallel workers for running shards")
    parser.add_argument("--verbose", action="store_true")
    return parser.parse_args()


def run():
    args = parse_args()
    setup_logging(args.verbose)
    started_at = datetime.utcnow().isoformat() + "Z"
    run_meta = {
        "app_version": APP_VERSION,
        "profile": args.profile,
        "started_at": started_at,
        "status": "running",
        "summary": {},
    }
    out_dir = _build_output_dir(args.output_dir, args.profile)
    ensure_dir(out_dir)

    try:
        profiles = load_profiles(args.config)
        if args.profile not in profiles:
            raise ValueError("Profile not found: %s" % args.profile)
        profile = profiles[args.profile]
        if not profile.schemas:
            raise ValueError("Profile.schemas cannot be empty")
        if not profile.resolved_password():
            raise ValueError("Password is empty. Use password_env or password.")
        if args.batch_size is not None:
            profile.batch_size = max(1, int(args.batch_size))
        if args.max_workers is not None:
            profile.max_workers = max(1, int(args.max_workers))
        if args.retry_count is not None:
            profile.retry_count = max(0, int(args.retry_count))
        if args.retry_backoff_ms is not None:
            profile.retry_backoff_ms = max(10, int(args.retry_backoff_ms))
        if args.shard_count is not None:
            profile.shard_count = max(1, int(args.shard_count))
        if args.shard_parallel_workers is not None:
            profile.shard_parallel_workers = max(0, int(args.shard_parallel_workers))

        snapshot, shard_plan, scan_stats = _scan_with_sharding(
            profile=profile,
            shard_count=profile.shard_count,
            shard_index=args.shard_index,
            shard_parallel_workers=profile.shard_parallel_workers,
        )

        current_path = os.path.join(out_dir, "current.schema.json")
        write_json(current_path, snapshot_to_dict(snapshot))
        logger.info("Wrote %s", current_path)

        baseline_path = args.baseline or profile.baseline_file
        diff_payload = None
        if baseline_path:
            baseline_dst = os.path.join(out_dir, "baseline.schema.json")
            copy_file(baseline_path, baseline_dst)
            baseline_snapshot = snapshot_from_dict(read_json(baseline_path))
            diff_payload = diff_snapshots(baseline_snapshot, snapshot)
            diff_path = os.path.join(out_dir, "diff.schema.json")
            write_json(diff_path, diff_payload)
            logger.info("Wrote %s", diff_path)
            if args.emit_repair_sql:
                repair_sql = generate_repair_sql(diff_payload, snapshot)
                repair_path = os.path.join(out_dir, "repair.sql")
                write_text(repair_path, repair_sql)
                logger.info("Wrote %s", repair_path)

        finished_at = datetime.utcnow().isoformat() + "Z"
        report_md = build_schema_report(
            profile=args.profile,
            db_type=profile.db_type,
            database=profile.database,
            started_at=started_at,
            finished_at=finished_at,
            diff_payload=diff_payload,
        )
        report_path = os.path.join(out_dir, "schema_report.md")
        write_text(report_path, report_md)
        logger.info("Wrote %s", report_path)

        retries_used = sum([int(x.get("retries_used", 0)) for x in scan_stats])
        tables_scanned = sum([int(x.get("tables_selected", 0)) for x in scan_stats])
        run_meta.update(
            {
                "status": "success",
                "finished_at": finished_at,
                "db_type": profile.db_type,
                "database": profile.database,
                "output_dir": out_dir,
                "tuning": {
                    "batch_size": profile.batch_size,
                    "max_workers": profile.max_workers,
                    "retry_count": profile.retry_count,
                    "retry_backoff_ms": profile.retry_backoff_ms,
                    "shard_count": profile.shard_count,
                    "shard_parallel_workers": profile.shard_parallel_workers,
                },
                "sharding": shard_plan,
                "scan_stats": {
                    "retries_used_total": retries_used,
                    "tables_scanned_total": tables_scanned,
                    "shards": scan_stats,
                },
                "summary": diff_payload.get("summary", {}) if diff_payload else {"snapshot_only": True},
            }
        )
        run_meta_path = os.path.join(out_dir, "run_meta.json")
        write_json(run_meta_path, run_meta)
        logger.info("Wrote %s", run_meta_path)
    except Exception as exc:
        finished_at = datetime.utcnow().isoformat() + "Z"
        error_context = {}
        if hasattr(exc, "stage_name"):
            error_context["stage_name"] = getattr(exc, "stage_name")
        if hasattr(exc, "attempts"):
            error_context["attempts"] = getattr(exc, "attempts")
        run_meta.update(
            {
                "status": "failed",
                "finished_at": finished_at,
                "error_type": type(exc).__name__,
                "error_message": str(exc),
                "error_context": error_context,
                "traceback": traceback.format_exc().splitlines()[-20:],
                "output_dir": out_dir,
            }
        )
        run_meta_path = os.path.join(out_dir, "run_meta.json")
        write_json(run_meta_path, run_meta)
        logger.error("Run failed. meta=%s", run_meta_path)
        raise


if __name__ == "__main__":
    run()

