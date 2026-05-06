from typing import Dict, List

from schema_scan.core.models import SchemaSnapshot


def generate_repair_sql(diff_payload: Dict[str, object], current: SchemaSnapshot) -> str:
    lines: List[str] = []
    lines.append("-- Generated suggestion SQL. Review manually before applying.")
    lines.append("-- This file is NEVER auto-executed by this tool.")
    lines.append("")

    table_map = {}
    for schema_name, schema in current.schemas.items():
        for table_name, table in schema.tables.items():
            table_map["%s.%s" % (schema_name, table_name)] = table

    for full_name in diff_payload.get("tables_added", []):
        lines.append("-- Missing in baseline (current has it): %s" % full_name)
        lines.append("-- Suggestion: create table in baseline or accept as intended drift.")
        lines.append("")

    for full_name in diff_payload.get("tables_removed", []):
        lines.append("-- Missing in current (baseline has it): %s" % full_name)
        lines.append("-- Suggestion: re-create table or update baseline.")
        lines.append("")

    changed = diff_payload.get("tables_changed", {})
    for full_name, change in changed.items():
        lines.append("-- Changes for table %s" % full_name)
        for row in change.get("columns_added", []):
            table = table_map.get(full_name)
            column = row["column"]
            if table and column in table.columns:
                col = table.columns[column]
                nullable = "" if col.nullable else " NOT NULL"
                default = "" if col.default is None else " DEFAULT %s" % col.default
                lines.append(
                    "ALTER TABLE %s ADD COLUMN %s %s%s%s;"
                    % (full_name, column, col.normalized_type, default, nullable)
                )
        for row in change.get("columns_removed", []):
            lines.append("-- Column removed: %s.%s (manual review required)" % (full_name, row["column"]))
        for row in change.get("columns_changed", []):
            lines.append("-- Column changed: %s.%s -> %s" % (full_name, row["column"], row["changes"]))
        lines.append("")

    if len(lines) <= 3:
        lines.append("-- No repair suggestion generated.")
    return "\n".join(lines)

