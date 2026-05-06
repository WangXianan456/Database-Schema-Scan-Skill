import json
import os
from dataclasses import dataclass, field
from typing import Dict, List, Optional


@dataclass
class ProfileConfig:
    name: str
    db_type: str
    host: str
    port: int
    database: str
    user: str
    password: Optional[str] = None
    password_env: Optional[str] = None
    schemas: List[str] = field(default_factory=list)
    table_allowlist: List[str] = field(default_factory=list)
    table_blocklist: List[str] = field(default_factory=list)
    baseline_file: Optional[str] = None
    batch_size: int = 200
    max_workers: int = 4
    retry_count: int = 2
    retry_backoff_ms: int = 300
    connect_timeout_seconds: int = 10
    shard_count: int = 1
    shard_parallel_workers: int = 0
    runtime_table_subset: List[str] = field(default_factory=list, repr=False)

    def resolved_password(self) -> str:
        if self.password:
            return self.password
        if self.password_env:
            value = os.getenv(self.password_env, "")
            if value:
                return value
        return ""


def load_profiles(config_path: str) -> Dict[str, ProfileConfig]:
    with open(config_path, "r", encoding="utf-8") as fh:
        data = json.load(fh)
    profiles = {}
    for name, raw in data.get("profiles", {}).items():
        profiles[name] = ProfileConfig(
            name=name,
            db_type=raw["db_type"].lower(),
            host=raw["host"],
            port=int(raw["port"]),
            database=raw["database"],
            user=raw["user"],
            password=raw.get("password"),
            password_env=raw.get("password_env"),
            schemas=raw.get("schemas", []),
            table_allowlist=raw.get("table_allowlist", []),
            table_blocklist=raw.get("table_blocklist", []),
            baseline_file=raw.get("baseline_file"),
            batch_size=max(1, int(raw.get("batch_size", 200))),
            max_workers=max(1, int(raw.get("max_workers", 4))),
            retry_count=max(0, int(raw.get("retry_count", 2))),
            retry_backoff_ms=max(10, int(raw.get("retry_backoff_ms", 300))),
            connect_timeout_seconds=max(1, int(raw.get("connect_timeout_seconds", 10))),
            shard_count=max(1, int(raw.get("shard_count", 1))),
            shard_parallel_workers=max(0, int(raw.get("shard_parallel_workers", 0))),
        )
    return profiles
