from dataclasses import dataclass, field
from typing import Dict, List, Optional


@dataclass
class ColumnDef:
    name: str
    normalized_type: str
    nullable: bool
    default: Optional[str]
    auto_increment: bool = False
    vendor_meta: Dict[str, str] = field(default_factory=dict)


@dataclass
class ConstraintDef:
    name: str
    columns: List[str]
    vendor_meta: Dict[str, str] = field(default_factory=dict)


@dataclass
class IndexDef:
    name: str
    columns: List[str]
    unique: bool
    primary: bool = False
    vendor_meta: Dict[str, str] = field(default_factory=dict)


@dataclass
class ForeignKeyDef:
    name: str
    columns: List[str]
    referenced_schema: str
    referenced_table: str
    referenced_columns: List[str]
    on_update: Optional[str] = None
    on_delete: Optional[str] = None
    vendor_meta: Dict[str, str] = field(default_factory=dict)


@dataclass
class TableDef:
    name: str
    columns: Dict[str, ColumnDef] = field(default_factory=dict)
    primary_key: List[str] = field(default_factory=list)
    unique_constraints: Dict[str, ConstraintDef] = field(default_factory=dict)
    indexes: Dict[str, IndexDef] = field(default_factory=dict)
    foreign_keys: Dict[str, ForeignKeyDef] = field(default_factory=dict)
    vendor_meta: Dict[str, str] = field(default_factory=dict)


@dataclass
class SchemaDef:
    name: str
    tables: Dict[str, TableDef] = field(default_factory=dict)


@dataclass
class SchemaSnapshot:
    db_type: str
    database: str
    schemas: Dict[str, SchemaDef] = field(default_factory=dict)
    version: str = "1.0"

