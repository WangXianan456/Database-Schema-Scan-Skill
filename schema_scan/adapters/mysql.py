from concurrent.futures import ThreadPoolExecutor, as_completed

from schema_scan.adapters.base import BaseAdapter
from schema_scan.adapters.common import build_table_filter, chunked, run_query_with_retry
from schema_scan.core.models import ColumnDef, ConstraintDef, ForeignKeyDef, IndexDef, SchemaDef, SchemaSnapshot, TableDef
from schema_scan.core.normalize import normalize_default, normalize_type


class MysqlAdapter(BaseAdapter):
    def scan(self):
        profile = self.profile
        snapshot = SchemaSnapshot(db_type="mysql", database=profile.database)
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
            _apply_constraints_and_indexes(snapshot, result["constraints_and_indexes"])
            _apply_foreign_keys(snapshot, result["foreign_keys"])

        self.last_scan_stats = {
            "db_type": "mysql",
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
            return [_scan_mysql_batch(self.profile, batch) for batch in batches]

        results = []
        with ThreadPoolExecutor(max_workers=workers) as executor:
            futures = [executor.submit(_scan_mysql_batch, self.profile, batch) for batch in batches]
            for future in as_completed(futures):
                results.append(future.result())
        return results

    def list_tables(self):
        profile = self.profile
        conn = _connect_mysql(profile)
        try:
            with conn.cursor() as cur:
                cur.execute("SET SESSION TRANSACTION READ ONLY")
                placeholders = ",".join(["%s"] * len(profile.schemas))
                sql = """
                SELECT table_schema, table_name
                FROM information_schema.tables
                WHERE table_type='BASE TABLE'
                  AND table_schema IN (%s)
                ORDER BY table_schema, table_name
                """ % (
                    placeholders,
                )
                rows, _ = run_query_with_retry(
                    cur=cur,
                    sql=sql,
                    params=tuple(profile.schemas),
                    stage_name="mysql.list_tables",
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
    for schema_name, table_name, column_name, column_type, is_nullable, column_default, extra in rows:
        table = _safe_table(snapshot, schema_name, table_name)
        if not table:
            continue
        auto_increment = "auto_increment" in (extra or "").lower()
        table.columns[column_name] = ColumnDef(
            name=column_name,
            normalized_type=normalize_type("mysql", column_type),
            nullable=is_nullable == "YES",
            default=normalize_default(column_default),
            auto_increment=auto_increment,
            vendor_meta={"raw_column_type": column_type, "extra": extra or ""},
        )


def _apply_constraints_and_indexes(snapshot, rows):
    bucket = {}
    for schema_name, table_name, index_name, non_unique, seq, col_name in rows:
        key = (schema_name, table_name, index_name, non_unique)
        bucket.setdefault(key, []).append((seq, col_name))
    for (schema_name, table_name, index_name, non_unique), cols in bucket.items():
        table = _safe_table(snapshot, schema_name, table_name)
        if not table:
            continue
        ordered = [c for _, c in sorted(cols, key=lambda x: x[0])]
        is_unique = int(non_unique) == 0
        is_primary = index_name == "PRIMARY"
        table.indexes[index_name] = IndexDef(name=index_name, columns=ordered, unique=is_unique, primary=is_primary)
        if is_primary:
            table.primary_key = ordered
        elif is_unique:
            table.unique_constraints[index_name] = ConstraintDef(name=index_name, columns=ordered)


def _apply_foreign_keys(snapshot, rows):
    bucket = {}
    for row in rows:
        schema_name, table_name, c_name, col_name, ordinal, ref_schema, ref_table, ref_col, on_update, on_delete = row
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


def _scan_mysql_batch(profile, table_batch):
    conn = _connect_mysql(profile)
    retries = 0
    try:
        with conn.cursor() as cur:
            cur.execute("SET SESSION TRANSACTION READ ONLY")
            columns, retry_used = _fetch_mysql_columns(cur, profile, table_batch)
            retries += retry_used
            constraints_and_indexes, retry_used = _fetch_mysql_constraints_and_indexes(cur, profile, table_batch)
            retries += retry_used
            foreign_keys, retry_used = _fetch_mysql_foreign_keys(cur, profile, table_batch)
            retries += retry_used
        return {
            "columns": columns,
            "constraints_and_indexes": constraints_and_indexes,
            "foreign_keys": foreign_keys,
            "retries": retries,
        }
    finally:
        conn.close()


def _fetch_mysql_columns(cur, profile, table_batch):
    table_filter, params = build_table_filter(table_batch, "c.table_schema", "c.table_name")
    sql = """
    SELECT
      c.table_schema,
      c.table_name,
      c.column_name,
      c.column_type,
      c.is_nullable,
      c.column_default,
      c.extra
    FROM information_schema.columns c
    WHERE %s
    ORDER BY c.table_schema, c.table_name, c.ordinal_position
    """ % (
        table_filter,
    )
    return run_query_with_retry(
        cur=cur,
        sql=sql,
        params=params,
        stage_name="mysql.columns",
        retry_count=profile.retry_count,
        backoff_ms=profile.retry_backoff_ms,
    )


def _fetch_mysql_constraints_and_indexes(cur, profile, table_batch):
    table_filter, params = build_table_filter(table_batch, "s.table_schema", "s.table_name")
    sql = """
    SELECT
      s.table_schema,
      s.table_name,
      s.index_name,
      s.non_unique,
      s.seq_in_index,
      s.column_name
    FROM information_schema.statistics s
    WHERE %s
    ORDER BY s.table_schema, s.table_name, s.index_name, s.seq_in_index
    """ % (
        table_filter,
    )
    return run_query_with_retry(
        cur=cur,
        sql=sql,
        params=params,
        stage_name="mysql.indexes",
        retry_count=profile.retry_count,
        backoff_ms=profile.retry_backoff_ms,
    )


def _fetch_mysql_foreign_keys(cur, profile, table_batch):
    table_filter, params = build_table_filter(table_batch, "kcu.table_schema", "kcu.table_name")
    sql = """
    SELECT
      kcu.table_schema,
      kcu.table_name,
      kcu.constraint_name,
      kcu.column_name,
      kcu.ordinal_position,
      kcu.referenced_table_schema,
      kcu.referenced_table_name,
      kcu.referenced_column_name,
      rc.update_rule,
      rc.delete_rule
    FROM information_schema.key_column_usage kcu
    JOIN information_schema.referential_constraints rc
      ON kcu.constraint_schema = rc.constraint_schema
     AND kcu.constraint_name = rc.constraint_name
    WHERE %s
      AND kcu.referenced_table_name IS NOT NULL
    ORDER BY kcu.table_schema, kcu.table_name, kcu.constraint_name, kcu.ordinal_position
    """ % (
        table_filter,
    )
    return run_query_with_retry(
        cur=cur,
        sql=sql,
        params=params,
        stage_name="mysql.foreign_keys",
        retry_count=profile.retry_count,
        backoff_ms=profile.retry_backoff_ms,
    )


def _connect_mysql(profile):
    try:
        import pymysql
    except ImportError:
        raise RuntimeError("Missing dependency: pymysql")

    return pymysql.connect(
        host=profile.host,
        port=profile.port,
        user=profile.user,
        password=profile.resolved_password(),
        database=profile.database,
        connect_timeout=profile.connect_timeout_seconds,
        read_timeout=30,
        write_timeout=30,
        charset="utf8mb4",
        cursorclass=pymysql.cursors.Cursor,
        autocommit=True,
    )
