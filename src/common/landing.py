"""Landing-zone helpers: file discovery, path parsing and path normalisation.

Everything here is plain Python so it can be unit tested without Spark or
Databricks. Notebooks pass in a ``list_dir`` callable built on dbutils.fs.ls.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import date
from fnmatch import fnmatchcase
from typing import Callable, Iterable
from urllib.parse import unquote_plus

PARTITION_PATTERN = re.compile(
    r"(?:^|/)delivery_date=(?P<delivery_date>\d{4}-\d{2}-\d{2})"
    r"/revision=(?P<revision>\d+)/"
)


@dataclass(frozen=True)
class LandingFile:
    path: str
    size: int
    modification_time: int | None = None


@dataclass(frozen=True)
class DirEntry:
    path: str
    name: str
    size: int
    is_dir: bool
    modification_time: int | None = None


def feed_root(base_url: str, source_system: str, feed_id: str) -> str:
    """Landing folder convention: <base>/<source_system>/<feed_id>."""
    if not base_url or not base_url.strip():
        raise ValueError("Landing base URL is empty")
    return f"{base_url.strip().rstrip('/')}/{source_system}/{feed_id}"


def normalize_path(path: str) -> str:
    """Compare paths from dbutils listings, _metadata.file_path and audit rows.

    Spark may URL-encode, and DBFS paths may or may not carry the ``dbfs:``
    scheme, so strip both differences away. Mirrors spark_normalized_path().
    """
    value = unquote_plus(path.strip())
    if value.startswith("dbfs:/"):
        value = value[len("dbfs:"):]
    return value.rstrip("/")


def parse_partition(path: str) -> tuple[date, str]:
    """Return (delivery_date, revision) from a landing file path."""
    match = PARTITION_PATTERN.search(normalize_path(path))
    if not match:
        raise ValueError(
            f"Path does not follow delivery_date=YYYY-MM-DD/revision=NN/: {path}"
        )
    delivery = date.fromisoformat(match.group("delivery_date"))
    return delivery, match.group("revision")


def list_matching_files(
    list_dir: Callable[[str], Iterable[DirEntry]],
    root: str,
    pattern: str,
) -> list[LandingFile]:
    """Walk ``root`` one pattern segment at a time and return matching files.

    Matching per segment keeps the walk limited to folders that can contain a
    match, instead of listing the whole landing tree.
    """
    segments = [s for s in pattern.strip("/").split("/") if s]
    if not segments:
        raise ValueError("source_path_pattern is empty")

    found: list[LandingFile] = []

    def walk(folder: str, depth: int) -> None:
        segment = segments[depth]
        last = depth == len(segments) - 1
        for entry in list_dir(folder):
            name = entry.name.rstrip("/")
            if not fnmatchcase(name, segment):
                continue
            if last and not entry.is_dir:
                found.append(
                    LandingFile(entry.path, entry.size, entry.modification_time)
                )
            elif not last and entry.is_dir:
                walk(entry.path, depth + 1)

    walk(root.rstrip("/") + "/", 0)
    return sorted(found, key=lambda f: f.path)


def dbutils_lister(dbutils) -> Callable[[str], list[DirEntry]]:
    """Adapt dbutils.fs.ls to the DirEntry shape. Missing folders list empty."""

    def list_dir(path: str) -> list[DirEntry]:
        try:
            items = dbutils.fs.ls(path)
        except Exception as error:  # noqa: BLE001 - dbutils raises a Java error
            if "FileNotFoundException" in str(error) or "does not exist" in str(error):
                return []
            raise
        return [
            DirEntry(
                path=item.path,
                name=item.name,
                size=item.size,
                is_dir=item.name.endswith("/"),
                modification_time=getattr(item, "modificationTime", None),
            )
            for item in items
        ]

    return list_dir


# Spark SQL expression equal to normalize_path(<column>), for joins in Spark.
def spark_normalized_path(column: str) -> str:
    return (
        f"regexp_replace(regexp_replace(url_decode(`{column}`), '^dbfs:', ''), '/+$', '')"
    )


def sanitize_column_name(name: str) -> str:
    """Make a source header usable as a Delta column name."""
    cleaned = re.sub(r"[^0-9a-zA-Z]+", "_", name.strip().lstrip("\ufeff")).strip("_")
    return cleaned.lower() or "unnamed"


def sql_string(value: str) -> str:
    """Quote a value as a Spark SQL string literal."""
    return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"
