import json
from dataclasses import asdict
from typing import Any

from schema_scan.core.models import SchemaSnapshot


def snapshot_to_dict(snapshot: SchemaSnapshot) -> Any:
    return asdict(snapshot)


def snapshot_to_json(snapshot: SchemaSnapshot) -> str:
    return json.dumps(snapshot_to_dict(snapshot), ensure_ascii=False, indent=2, sort_keys=True)


def snapshot_from_dict(payload: Any) -> SchemaSnapshot:
    # Keep parser simple for baseline reloading; trusted generated format expected.
    from schema_scan.core.models import (
        ColumnDef,
        ConstraintDef,
        ForeignKeyDef,
        IndexDef,
        SchemaDef,
        TableDef,
    )

    snapshot = SchemaSnapshot(
        db_type=payload["db_type"],
        database=payload["database"],
        version=payload.get("version", "1.0"),
    )
    for schema_name, schema_obj in payload.get("schemas", {}).items():
        schema = SchemaDef(name=schema_name)
        for table_name, table_obj in schema_obj.get("tables", {}).items():
            table = TableDef(name=table_name, vendor_meta=table_obj.get("vendor_meta", {}))
            for col_name, col_obj in table_obj.get("columns", {}).items():
                table.columns[col_name] = ColumnDef(
                    name=col_name,
                    normalized_type=col_obj["normalized_type"],
                    nullable=bool(col_obj["nullable"]),
                    default=col_obj.get("default"),
                    auto_increment=bool(col_obj.get("auto_increment", False)),
                    vendor_meta=col_obj.get("vendor_meta", {}),
                )
            table.primary_key = list(table_obj.get("primary_key", []))
            for c_name, c_obj in table_obj.get("unique_constraints", {}).items():
                table.unique_constraints[c_name] = ConstraintDef(
                    name=c_name,
                    columns=list(c_obj.get("columns", [])),
                    vendor_meta=c_obj.get("vendor_meta", {}),
                )
            for i_name, i_obj in table_obj.get("indexes", {}).items():
                table.indexes[i_name] = IndexDef(
                    name=i_name,
                    columns=list(i_obj.get("columns", [])),
                    unique=bool(i_obj.get("unique", False)),
                    primary=bool(i_obj.get("primary", False)),
                    vendor_meta=i_obj.get("vendor_meta", {}),
                )
            for f_name, f_obj in table_obj.get("foreign_keys", {}).items():
                table.foreign_keys[f_name] = ForeignKeyDef(
                    name=f_name,
                    columns=list(f_obj.get("columns", [])),
                    referenced_schema=f_obj.get("referenced_schema", ""),
                    referenced_table=f_obj.get("referenced_table", ""),
                    referenced_columns=list(f_obj.get("referenced_columns", [])),
                    on_update=f_obj.get("on_update"),
                    on_delete=f_obj.get("on_delete"),
                    vendor_meta=f_obj.get("vendor_meta", {}),
                )
            schema.tables[table_name] = table
        snapshot.schemas[schema_name] = schema
    return snapshot

