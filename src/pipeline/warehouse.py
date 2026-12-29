"""DuckDB warehouse: a thin context object the DAG nodes transform against.

DuckDB rather than SQLite because the transformations are analytical — window
functions over encounters, wide aggregations per patient — and because it reads
CSV directly, which is what a landing zone actually looks like.

The context carries a watermark store so incremental nodes can process only new
rows. That is the part most hand-rolled pipelines skip, and it is the difference
between a pipeline that re-processes the world every night and one that does not.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path

import duckdb
import pandas as pd


@dataclass
class Warehouse:
    db_path: str | Path
    raw_dir: str | Path
    watermark_path: str | Path
    con: duckdb.DuckDBPyConnection = field(init=False)
    watermarks: dict = field(init=False)

    def __post_init__(self):
        self.db_path = Path(self.db_path)
        self.raw_dir = Path(self.raw_dir)
        self.watermark_path = Path(self.watermark_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.con = duckdb.connect(str(self.db_path))
        self.con.execute("CREATE SCHEMA IF NOT EXISTS staging")
        self.con.execute("CREATE SCHEMA IF NOT EXISTS marts")
        self.watermarks = (
            json.loads(self.watermark_path.read_text())
            if self.watermark_path.exists() else {}
        )

    # -- helpers ---------------------------------------------------------

    def sql(self, query: str) -> pd.DataFrame:
        return self.con.execute(query).df()

    def execute(self, query: str) -> None:
        self.con.execute(query)

    def create_table_as(self, name: str, select: str) -> int:
        """Replace a table from a SELECT and return its row count."""
        self.con.execute(f"CREATE OR REPLACE TABLE {name} AS {select}")
        return int(self.con.execute(f"SELECT count(*) FROM {name}").fetchone()[0])

    def table_exists(self, name: str) -> bool:
        schema, _, table = name.partition(".")
        return bool(
            self.con.execute(
                "SELECT count(*) FROM information_schema.tables "
                "WHERE table_schema = ? AND table_name = ?",
                [schema, table],
            ).fetchone()[0]
        )

    def row_count(self, name: str) -> int:
        return int(self.con.execute(f"SELECT count(*) FROM {name}").fetchone()[0])

    def raw(self, name: str) -> str:
        """SQL expression reading a landing-zone CSV.

        ``all_varchar`` on purpose: the landing zone must not silently coerce.
        A column DuckDB guesses as INTEGER will reject the one malformed row
        that the quality suite exists to find, and the row disappears before
        anything can flag it. Casting happens in staging, explicitly.
        """
        path = self.raw_dir / f"{name}.csv"
        return f"read_csv_auto('{path.as_posix()}', header=true, all_varchar=true)"

    # -- incremental support ---------------------------------------------

    def get_watermark(self, node: str, default: str = "1900-01-01") -> str:
        return self.watermarks.get(node, default)

    def set_watermark(self, node: str, value: str) -> None:
        self.watermarks[node] = value
        self.watermark_path.parent.mkdir(parents=True, exist_ok=True)
        self.watermark_path.write_text(json.dumps(self.watermarks, indent=2))

    def close(self) -> None:
        self.con.close()
