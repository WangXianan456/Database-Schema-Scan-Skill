import logging
from concurrent.futures import ThreadPoolExecutor, as_completed

from schema_scan.adapters.base import BaseAdapter
from schema_scan.adapters.common import build_table_filter, chunked, run_query_with_retry
from schema_scan.core.models import ColumnDef, ConstraintDef, ForeignKeyDef, IndexDef, SchemaDef, SchemaSnapshot, TableDef
from schema_scan.core.normalize import normalize_default, normalize_type

logger = logging.getLogger(__name__)


class PostgresAdapter(BaseAdapter):
    def scan(self):
        profile = self.profile
        snapshot = SchemaSnapshot(db_type="postgresql", database=profile.database)
        tables = self.list_tables()
        for schema_name, table_name in tables:
            schema = snapshot.schemas.get(schema_name)
            if not schema:
                schema = SchemaDef(name=schema_name)
                snapshot.schemas[schema_name] = schema
            schema.tables[table_name] = TableDef(name=table_name)

        batches = list(chunked(tables, profile.batch_size))
        retries_total = 0
        for result in self._scan_batches(batches):
            retries_total += result["retries"]
            _apply_columns(snapshot, result["columns"])
            _apply_constraints(snapshot, result["constraints"])
            _apply_foreign_keys(snapshot, result["foreign_keys"])
            _apply_indexes(snapshot, result["indexes"])

        self.last_scan_stats = {
            "db_type": "postgresql",
            "tables_selected": len(tables),
            "batches": len(batches),
            "batch_size": profile.batch_size,
            "max_workers": profile.max_workers,
            "retries_used": retries_total,
        }
        return snapshot

    def _scan_batches(self, batches):
        if not batches:
            return []
        workers = min(max(1, self.profile.max_workers), len(batches))
        if workers == 1:
            return [_scan_pg_batch(self.profile, batch) for batch in batches]

        results = []
        with ThreadPoolExecutor(max_workers=workers) as executor:
            future_map = {executor.submit(_scan_pg_batch, self.profile, batch): batch for batch in batches}
            for future in as_completed(future_map):
                results.append(future.result())
        return results

    def list_tables(self):
        conn = _connect_pg(self.profile)
        profile = self.profile
        try:
            with conn:
                with conn.cursor() as cur:
                    cur.execute("SET default_transaction_read_only = on;")
                    sql = """
                    SELECT table_schema, table_name
                    FROM information_schema.tables
                    WHERE table_type = 'BASE TABLE'
                      AND table_schema = ANY(%s)
                    ORDER BY table_schema, table_name
                    """
                    rows, _ = run_query_with_retry(
                        cur=cur,
                        sql=sql,
                        params=(profile.schemas,),
                        stage_name="pg.list_tables",
                        retry_count=profile.retry_count,
                        backoff_ms=profile.retry_backoff_ms,
                    )
            selected = []
            for schema_name, table_name in rows:
                if _table_allowed(
                    schema_name,
                    table_name,
                    profile.table_allowlist,
                    profile.table_blocklist,
                    profile.runtime_table_subset,
                ):
                    selected.append((schema_name, table_name))
            return selected
        finally:
            conn.close()


def _table_allowed(schema_name, table_name, allowlist, blocklist, runtime_subset):
    full_name = "%s.%s" % (schema_name, table_name)
    if runtime_subset and full_name not in runtime_subset:
        return False
    if allowlist and full_name not in allowlist and table_name not in allowlist:
        return False
    if blocklist and (full_name in blocklist or table_name in blocklist):
        return False
    return True


def _safe_table(snapshot, schema_name, table_name):
    schema = snapshot.schemas.get(schema_name)
    if not schema:
        return None
    return schema.tables.get(table_name)


def _apply_columns(snapshot, rows):
    for schema_name, table_name, column_name, data_type, is_nullable, column_default, is_identity in rows:
        table = _safe_table(snapshot, schema_name, table_name)
        if not table:
            continue
        auto_increment = (is_identity == "YES") or (column_default or "").startswith("nextval(")
        table.columns[column_name] = ColumnDef(
            name=column_name,
            normalized_type=normalize_type("postgresql", data_type),
            nullable=is_nullable == "YES",
            default=normalize_default(column_default),
            auto_increment=auto_increment,
            vendor_meta={"raw_data_type": data_type},
        )


def _apply_constraints(snapshot, rows):
    bucket = {}
    for row in rows:
        schema_name, table_name, c_name, c_type, col_name, ordinal = row
        key = (schema_name, table_name, c_name, c_type)
        bucket.setdefault(key, []).append((ordinal, col_name))
    for (schema_name, table_name, c_name, c_type), cols in bucket.items():
        table = _safe_table(snapshot, schema_name, table_name)
        if not table:
            continue
        ordered = [c for _, c in sorted(cols, key=lambda x: x[0])]
        if c_type == "PRIMARY KEY":
            table.primary_key = ordered
            table.indexes[c_name] = IndexDef(name=c_name, columns=ordered, unique=True, primary=True)
        else:
            table.unique_constraints[c_name] = ConstraintDef(name=c_name, columns=ordered)


def _apply_foreign_keys(snapshot, rows):
    bucket = {}
    for row in rows:
        schema_name, table_name, c_name, col_name, ref_schema, ref_table, ref_col, on_update, on_delete, ordinal = row
        key = (schema_name, table_name, c_name, ref_schema, ref_table, on_update, on_delete)
        bucket.setdefault(key, []).append((ordinal, col_name, ref_col))
    for key, cols in bucket.items():
        schema_name, table_name, c_name, ref_schema, ref_table, on_update, on_delete = key
        table = _safe_table(snapshot, schema_name, table_name)
        if not table:
            continue
        ordered = sorted(cols, key=lambda x: x[0])
        table.foreign_keys[c_name] = ForeignKeyDef(
            name=c_name,
            columns=[x[1] for x in ordered],
            referenced_schema=ref_schema,
            referenced_table=ref_table,
            referenced_columns=[x[2] for x in ordered],
            on_update=on_update,
            on_delete=on_delete,
        )


def _apply_indexes(snapshot, rows):
    for schema_name, table_name, idx_name, idx_def in rows:
        table = _safe_table(snapshot, schema_name, table_name)
        if not table:
            continue
        if idx_name in table.indexes:
            continue
        upper = idx_def.upper()
        unique = "UNIQUE INDEX" in upper
        col_part = idx_def.split("(", 1)[1].rsplit(")", 1)[0] if "(" in idx_def and ")" in idx_def else ""
        cols = [x.strip().strip('"') for x in col_part.split(",") if x.strip()]
        table.indexes[idx_name] = IndexDef(
            name=idx_name,
            columns=cols,
            unique=unique,
            primary=False,
            vendor_meta={"indexdef": idx_def},
        )


def _scan_pg_batch(profile, table_batch):
    conn = _connect_pg(profile)
    retries = 0
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute("SET default_transaction_read_only = on;")
                columns, retry_used = _fetch_pg_columns(cur, profile, table_batch)
                retries += retry_used
                constraints, retry_used = _fetch_pg_constraints(cur, profile, table_batch)
                retries += retry_used
                foreign_keys, retry_used = _fetch_pg_foreign_keys(cur, profile, table_batch)
                retries += retry_used
                indexes, retry_used = _fetch_pg_indexes(cur, profile, table_batch)
                retries += retry_used
        return {
            "columns": columns,
            "constraints": constraints,
            "foreign_keys": foreign_keys,
            "indexes": indexes,
            "retries": retries,
        }
    finally:
        conn.close()


def _fetch_pg_columns(cur, profile, table_batch):
    table_filter, table_params = build_table_filter(table_batch, "c.table_schema", "c.table_name")
    sql = """
    SELECT
      c.table_schema,
      c.table_name,
      c.column_name,
      c.data_type,
      c.is_nullable,
      c.column_default,
      c.is_identity
    FROM information_schema.columns c
    WHERE %s
    ORDER BY c.table_schema, c.table_name, c.ordinal_position
    """ % (
        table_filter,
    )
    return run_query_with_retry(
        cur=cur,
        sql=sql,
        params=table_params,
        stage_name="pg.columns",
        retry_count=profile.retry_count,
        backoff_ms=profile.retry_backoff_ms,
    )


def _fetch_pg_constraints(cur, profile, table_batch):
    table_filter, table_params = build_table_filter(table_batch, "tc.table_schema", "tc.table_name")
    sql = """
    SELECT
      tc.table_schema,
      tc.table_name,
      tc.constraint_name,
      tc.constraint_type,
      kcu.column_name,
      kcu.ordinal_position
    FROM information_schema.table_constraints tc
    JOIN information_schema.key_column_usage kcu
      ON tc.constraint_name = kcu.constraint_name
     AND tc.table_schema = kcu.table_schema
     AND tc.table_name = kcu.table_name
    WHERE %s
      AND tc.constraint_type IN ('PRIMARY KEY', 'UNIQUE')
    ORDER BY tc.table_schema, tc.table_name, tc.constraint_name, kcu.ordinal_position
    """ % (
        table_filter,
    )
    return run_query_with_retry(
        cur=cur,
        sql=sql,
        params=table_params,
        stage_name="pg.constraints",
        retry_count=profile.retry_count,
        backoff_ms=profile.retry_backoff_ms,
    )


def _fetch_pg_foreign_keys(cur, profile, table_batch):
    table_filter, table_params = build_table_filter(table_batch, "tc.table_schema", "tc.table_name")
    sql = """
    SELECT
      tc.table_schema,
      tc.table_name,
      tc.constraint_name,
      kcu.column_name,
      ccu.table_schema AS foreign_schema,
      ccu.table_name AS foreign_table,
      ccu.column_name AS foreign_column,
      rc.update_rule,
      rc.delete_rule,
      kcu.ordinal_position
    FROM information_schema.table_constraints tc
    JOIN information_schema.key_column_usage kcu
      ON tc.constraint_name = kcu.constraint_name
     AND tc.table_schema = kcu.table_schema
     AND tc.table_name = kcu.table_name
    JOIN information_schema.constraint_column_usage ccu
      ON ccu.constraint_name = tc.constraint_name
     AND ccu.constraint_schema = tc.table_schema
    JOIN information_schema.referential_constraints rc
      ON rc.constraint_name = tc.constraint_name
     AND rc.constraint_schema = tc.table_schema
    WHERE tc.constraint_type = 'FOREIGN KEY'
      AND %s
    ORDER BY tc.table_schema, tc.table_name, tc.constraint_name, kcu.ordinal_position
    """ % (
        table_filter,
    )
    return run_query_with_retry(
        cur=cur,
        sql=sql,
        params=table_params,
        stage_name="pg.foreign_keys",
        retry_count=profile.retry_count,
        backoff_ms=profile.retry_backoff_ms,
    )


def _fetch_pg_indexes(cur, profile, table_batch):
    table_filter, table_params = build_table_filter(table_batch, "i.schemaname", "i.tablename")
    sql = """
    SELECT
      i.schemaname,
      i.tablename,
      i.indexname,
      i.indexdef
    FROM pg_indexes i
    WHERE %s
    ORDER BY i.schemaname, i.tablename, i.indexname
    """ % (
        table_filter,
    )
    return run_query_with_retry(
        cur=cur,
        sql=sql,
        params=table_params,
        stage_name="pg.indexes",
        retry_count=profile.retry_count,
        backoff_ms=profile.retry_backoff_ms,
    )


def _connect_pg(profile):
    try:
        import psycopg2
    except ImportError:
        raise RuntimeError("Missing dependency: psycopg2")
    return psycopg2.connect(
        host=profile.host,
        port=profile.port,
        dbname=profile.database,
        user=profile.user,
        password=profile.resolved_password(),
        connect_timeout=profile.connect_timeout_seconds,
    )
