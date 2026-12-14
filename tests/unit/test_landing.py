from datetime import date

import pytest

from common.landing import (
    DirEntry,
    feed_root,
    list_matching_files,
    normalize_path,
    parse_partition,
    sql_string,
)

PATTERN = "delivery_date=*/revision=*/sales_day_*.csv"


def local_lister(base):
    def list_dir(path):
        folder = base / path.replace("root:/", "").strip("/")
        return [
            DirEntry(
                path=f"root:/{p.relative_to(base).as_posix()}" + ("/" if p.is_dir() else ""),
                name=p.name + ("/" if p.is_dir() else ""),
                size=0 if p.is_dir() else p.stat().st_size,
                is_dir=p.is_dir(),
            )
            for p in sorted(folder.iterdir())
        ] if folder.is_dir() else []
    return list_dir


def test_lists_only_matching_files(tmp_path, sample_landing):
    names = [
        f.path.split("/")[-1]
        for f in list_matching_files(local_lister(sample_landing), "root:/", PATTERN)
    ]
    assert names == [
        "sales_day_20261130.csv",
        "sales_day_20261130.csv",
        "sales_day_20261201.csv",
    ]

    (tmp_path / "delivery_date=2026-12-01" / "revision=01").mkdir(parents=True)
    (tmp_path / "delivery_date=2026-12-01" / "revision=01" / "notes.txt").write_text("x")
    (tmp_path / "other").mkdir()
    (tmp_path / "other" / "sales_day_1.csv").write_text("x")
    assert list_matching_files(local_lister(tmp_path), "root:/", PATTERN) == []


def test_missing_root_lists_nothing(tmp_path):
    assert list_matching_files(local_lister(tmp_path / "nope"), "root:/", PATTERN) == []


def test_parse_partition():
    path = "abfss://landing@acct.dfs.core.windows.net/ecommerce/retail_sales/delivery_date=2026-12-01/revision=02/sales_day_1.csv"
    assert parse_partition(path) == (date(2026, 12, 1), "02")
    assert parse_partition("dbfs:/x/delivery_date%3D2026-12-01/revision%3D7/a.csv") == (
        date(2026, 12, 1),
        "7",
    )
    with pytest.raises(ValueError):
        parse_partition("/x/delivery_date=2026-13-01/revision=01/a.csv")
    with pytest.raises(ValueError):
        parse_partition("/x/revision=01/a.csv")


def test_normalize_and_quote():
    assert normalize_path("dbfs:/Volumes/a/b%20c/") == "/Volumes/a/b c"
    assert sql_string("it's") == "'it\\'s'"
    assert feed_root("abfss://c@a/landing/", "ecommerce", "retail_sales") == (
        "abfss://c@a/landing/ecommerce/retail_sales"
    )
    with pytest.raises(ValueError):
        feed_root(" ", "ecommerce", "retail_sales")
