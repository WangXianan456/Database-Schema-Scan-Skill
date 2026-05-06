from typing import Optional


PG_TYPE_SYNONYM = {
    "int2": "smallint",
    "int4": "integer",
    "int8": "bigint",
    "varchar": "varchar",
    "character varying": "varchar",
    "bool": "boolean",
    "float8": "double precision",
}

MYSQL_TYPE_SYNONYM = {
    "int": "integer",
    "tinyint": "tinyint",
    "mediumint": "mediumint",
    "bigint": "bigint",
    "varchar": "varchar",
    "datetime": "timestamp",
}


def normalize_type(db_type: str, raw_type: str) -> str:
    value = (raw_type or "").strip().lower()
    if not value:
        return "unknown"
    if db_type == "postgresql":
        return PG_TYPE_SYNONYM.get(value, value)
    if db_type == "mysql":
        base = value.split("(")[0].strip()
        return MYSQL_TYPE_SYNONYM.get(base, base)
    return value


def normalize_default(raw_default: Optional[str]) -> Optional[str]:
    if raw_default is None:
        return None
    value = raw_default.strip()
    if not value:
        return None
    normalized = value.lower().replace(" ", "")
    if normalized in {"now()", "current_timestamp", "current_timestamp()"}:
        return "CURRENT_TIMESTAMP"
    if normalized in {"null", "defaultnull"}:
        return None
    return value

