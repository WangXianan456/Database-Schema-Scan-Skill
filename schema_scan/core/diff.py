import hashlib
import json
from typing import Dict, List, Tuple

from schema_scan.core.models import ColumnDef, SchemaSnapshot, TableDef


def _all_tables(snapshot: SchemaSnapshot) -> Dict[str, TableDef]:
    result: Dict[str, TableDef] = {}
    for schema_name, schema in snapshot.schemas.items():
        for table_name, table in schema.tables.items():
            result["%s.%s" % (schema_name, table_name)] = table
    return result


def _column_change(before: ColumnDef, after: ColumnDef) -> Dict[str, Tuple[str, str]]:
    changes = {}
    if before.normalized_type != after.normalized_type:
        changes["type"] = (before.normalized_type, after.normalized_type)
    if before.nullable != after.nullable:
        changes["nullable"] = (str(before.nullable), str(after.nullable))
    if before.default != after.default:
        changes["default"] = (str(before.default), str(after.default))
    if before.auto_increment != after.auto_increment:
        changes["auto_increment"] = (str(before.auto_increment), str(after.auto_increment))
    return changes


def _table_fingerprint(table: TableDef) -> str:
    payload = {
        "columns": [
            {
                "name": col.name,
                "type": col.normalized_type,
                "nullable": bool(col.nullable),
                "default": col.default,
                "auto_increment": bool(col.auto_increment),
            }
            for _, col in sorted(table.columns.items(), key=lambda x: x[0])
        ],
        "primary_key": list(table.primary_key),
        "unique_constraints": {
            k: list(v.columns) for k, v in sorted(table.unique_constraints.items(), key=lambda x: x[0])
        },
        "indexes": {
            k: {"columns": list(v.columns), "unique": bool(v.unique), "primary": bool(v.primary)}
            for k, v in sorted(table.indexes.items(), key=lambda x: x[0])
        },
        "foreign_keys": {
            k: {
                "columns": list(v.columns),
                "referenced_schema": v.referenced_schema,
                "referenced_table": v.referenced_table,
                "referenced_columns": list(v.referenced_columns),
                "on_update": v.on_update,
                "on_delete": v.on_delete,
            }
            for k, v in sorted(table.foreign_keys.items(), key=lambda x: x[0])
        },
    }
    body = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(body.encode("utf-8")).hexdigest()


def _compare_table(before: TableDef, after: TableDef) -> Dict[str, List[Dict[str, object]]]:
    table_diff = {
        "columns_added": [],
        "columns_removed": [],
        "columns_changed": [],
        "pk_changed": [],
        "unique_changed": [],
        "index_changed": [],
        "fk_changed": [],
    }
    before_cols = set(before.columns.keys())
    after_cols = set(after.columns.keys())
    for c in sorted(after_cols - before_cols):
        table_diff["columns_added"].append({"column": c, "new": after.columns[c].__dict__})
    for c in sorted(before_cols - after_cols):
        table_diff["columns_removed"].append({"column": c, "old": before.columns[c].__dict__})
    for c in sorted(before_cols & after_cols):
        col_changes = _column_change(before.columns[c], after.columns[c])
        if col_changes:
            table_diff["columns_changed"].append({"column": c, "changes": col_changes})

    if before.primary_key != after.primary_key:
        table_diff["pk_changed"].append({"old": before.primary_key, "new": after.primary_key})

    before_unique = {k: v.columns for k, v in before.unique_constraints.items()}
    after_unique = {k: v.columns for k, v in after.unique_constraints.items()}
    if before_unique != after_unique:
        table_diff["unique_changed"].append({"old": before_unique, "new": after_unique})

    before_idx = {k: {"columns": v.columns, "unique": v.unique} for k, v in before.indexes.items()}
    after_idx = {k: {"columns": v.columns, "unique": v.unique} for k, v in after.indexes.items()}
    if before_idx != after_idx:
        table_diff["index_changed"].append({"old": before_idx, "new": after_idx})

    before_fk = {
        k: {
            "columns": v.columns,
            "ref": "%s.%s(%s)" % (v.referenced_schema, v.referenced_table, ",".join(v.referenced_columns)),
            "on_update": v.on_update,
            "on_delete": v.on_delete,
        }
        for k, v in before.foreign_keys.items()
    }
    after_fk = {
        k: {
            "columns": v.columns,
            "ref": "%s.%s(%s)" % (v.referenced_schema, v.referenced_table, ",".join(v.referenced_columns)),
            "on_update": v.on_update,
            "on_delete": v.on_delete,
        }
        for k, v in after.foreign_keys.items()
    }
    if before_fk != after_fk:
        table_diff["fk_changed"].append({"old": before_fk, "new": after_fk})
    return table_diff


def diff_snapshots(baseline: SchemaSnapshot, current: SchemaSnapshot) -> Dict[str, object]:
    old_tables = _all_tables(baseline)
    new_tables = _all_tables(current)
    old_names = set(old_tables.keys())
    new_names = set(new_tables.keys())

    added = sorted(new_names - old_names)
    removed = sorted(old_names - new_names)
    shared = sorted(old_names & new_names)

    changed = {}
    fingerprint_skipped = 0
    for t in shared:
        if _table_fingerprint(old_tables[t]) == _table_fingerprint(new_tables[t]):
            fingerprint_skipped += 1
            continue
        td = _compare_table(old_tables[t], new_tables[t])
        if any(td[key] for key in td):
            changed[t] = td

    summary = {
        "tables_added": len(added),
        "tables_removed": len(removed),
        "tables_changed": len(changed),
        "tables_unchanged": len(shared) - len(changed),
        "tables_fingerprint_equal": fingerprint_skipped,
    }
    return {
        "summary": summary,
        "tables_added": added,
        "tables_removed": removed,
        "tables_changed": changed,
        "fingerprint_skipped_tables": fingerprint_skipped,
    }
