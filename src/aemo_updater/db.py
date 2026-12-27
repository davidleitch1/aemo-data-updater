"""Small DuckDB helpers shared by the collector and the repair scripts."""
from __future__ import annotations


def register(con, name: str, df) -> None:
    """con.register, safe when an earlier result on `con` was only part-read.

    DuckDB 2.0 raises ResourceInUseException if register() follows e.g. execute(...).fetchone();
    running and exhausting a statement releases that result. Works the same on 1.x."""
    con.execute("SELECT 1").fetchall()
    con.register(name, df)
