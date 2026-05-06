import logging
import time
from typing import Iterable, List, Sequence, Tuple

logger = logging.getLogger(__name__)


class AdapterQueryError(RuntimeError):
    def __init__(self, stage_name: str, attempts: int, original: Exception):
        super(AdapterQueryError, self).__init__(
            "Query failed at stage=%s after attempts=%s: %s" % (stage_name, attempts, type(original).__name__)
        )
        self.stage_name = stage_name
        self.attempts = attempts
        self.original = original


def chunked(items: Sequence[Tuple[str, str]], size: int) -> Iterable[List[Tuple[str, str]]]:
    step = max(1, int(size))
    index = 0
    total = len(items)
    while index < total:
        yield list(items[index : index + step])
        index += step


def build_table_filter(table_pairs: Sequence[Tuple[str, str]], schema_col: str, table_col: str):
    if not table_pairs:
        return "1=0", tuple()
    clauses = []
    params = []
    for schema_name, table_name in table_pairs:
        clauses.append("(%s = %%s AND %s = %%s)" % (schema_col, table_col))
        params.extend([schema_name, table_name])
    return "(" + " OR ".join(clauses) + ")", tuple(params)


def run_query_with_retry(cur, sql, params, stage_name: str, retry_count: int, backoff_ms: int):
    attempts = retry_count + 1
    retries_used = 0
    for attempt in range(1, attempts + 1):
        try:
            cur.execute(sql, params)
            return cur.fetchall(), retries_used
        except Exception as exc:
            if attempt >= attempts:
                raise AdapterQueryError(stage_name=stage_name, attempts=attempts, original=exc)
            retries_used += 1
            sleep_s = (backoff_ms * attempt) / 1000.0
            logger.warning(
                "Query stage retry: stage=%s attempt=%s/%s wait=%.2fs error=%s",
                stage_name,
                attempt,
                attempts,
                sleep_s,
                type(exc).__name__,
            )
            time.sleep(sleep_s)
    return [], retries_used
