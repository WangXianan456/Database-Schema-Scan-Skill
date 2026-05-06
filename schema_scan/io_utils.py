import json
import os
import shutil
from typing import Any


def ensure_dir(path: str):
    if not os.path.isdir(path):
        os.makedirs(path)


def write_json(path: str, payload: Any):
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(payload, fh, ensure_ascii=False, indent=2, sort_keys=True)


def write_text(path: str, content: str):
    with open(path, "w", encoding="utf-8") as fh:
        fh.write(content)


def copy_file(src: str, dst: str):
    shutil.copy2(src, dst)


def read_json(path: str) -> Any:
    with open(path, "r", encoding="utf-8") as fh:
        return json.load(fh)

