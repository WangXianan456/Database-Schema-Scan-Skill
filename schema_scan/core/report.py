from datetime import datetime
from typing import Dict, List


def _fmt_list(items: List[str]) -> str:
    if not items:
        return "- (none)"
    return "\n".join("- %s" % item for item in items)


def build_schema_report(
    profile: str,
    db_type: str,
    database: str,
    started_at: str,
    finished_at: str,
    diff_payload: Dict[str, object] = None,
) -> str:
    lines = [
        "# Schema Compare Report",
        "",
        "## Run Info",
        "- profile: `%s`" % profile,
        "- db_type: `%s`" % db_type,
        "- database: `%s`" % database,
        "- started_at: `%s`" % started_at,
        "- finished_at: `%s`" % finished_at,
        "- generated_at: `%s`" % datetime.utcnow().isoformat() + "Z",
        "",
    ]
    if not diff_payload:
        lines.extend(
            [
                "## Diff Summary",
                "No baseline provided. Snapshot-only run.",
                "",
            ]
        )
        return "\n".join(lines)

    summary = diff_payload.get("summary", {})
    lines.extend(
        [
            "## Diff Summary",
            "- tables_added: `%s`" % summary.get("tables_added", 0),
            "- tables_removed: `%s`" % summary.get("tables_removed", 0),
            "- tables_changed: `%s`" % summary.get("tables_changed", 0),
            "- tables_unchanged: `%s`" % summary.get("tables_unchanged", 0),
            "- fingerprint_skipped: `%s`" % summary.get("tables_fingerprint_equal", 0),
            "",
            "## Tables Added",
            _fmt_list(diff_payload.get("tables_added", [])),
            "",
            "## Tables Removed",
            _fmt_list(diff_payload.get("tables_removed", [])),
            "",
            "## Tables Changed",
        ]
    )

    changed = diff_payload.get("tables_changed", {})
    if not changed:
        lines.append("- (none)")
        return "\n".join(lines)

    for table, change in changed.items():
        lines.append("### %s" % table)
        for key in ["columns_added", "columns_removed", "columns_changed", "pk_changed", "unique_changed", "index_changed", "fk_changed"]:
            rows = change.get(key, [])
            lines.append("- %s: %s" % (key, len(rows)))
    return "\n".join(lines)
