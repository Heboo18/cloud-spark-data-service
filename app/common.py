"""Helpers shared by the web app and the Spark job scripts (no Spark import here)."""
import json
import os
import re

DATA_ROOT = os.environ.get("DATA_ROOT", "/data")

_BAD = re.compile(r"[^0-9A-Za-z_]+")


def clean_name(name: str) -> str:
    """Make a column name safe for Spark/Parquet (letters, digits, underscore)."""
    n = _BAD.sub("_", str(name).strip()).strip("_")
    if not n:
        n = "col"
    if n[0].isdigit():
        n = "c_" + n
    return n


def clean_names(names):
    out, seen = [], {}
    for n in names:
        c = clean_name(n)
        if c in seen:
            seen[c] += 1
            c = f"{c}_{seen[c]}"
        else:
            seen[c] = 0
        out.append(c)
    return out


def path(*parts) -> str:
    return os.path.join(DATA_ROOT, *parts)


def read_json(p, default=None):
    try:
        with open(p, "r", encoding="utf-8") as f:
            return json.load(f)
    except (FileNotFoundError, json.JSONDecodeError):
        return default


def write_json(p, obj):
    os.makedirs(os.path.dirname(p), exist_ok=True)
    tmp = p + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=2, default=str)
    os.replace(tmp, p)
