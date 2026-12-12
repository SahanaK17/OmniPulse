"""Execute analytical SQL queries against the PostgreSQL warehouse."""

from __future__ import annotations

import argparse
from pathlib import Path

import psycopg2

from config.settings import PROJECT_ROOT, get_settings
from ingestion.common.logging_utils import configure_logging


def run_analytical_queries(sql_path: Path | None = None) -> list[tuple[str, list[str], list[tuple]]]:
    """Run all queries in `analytical_queries.sql` and return results."""
    settings = get_settings()
    path = sql_path or (PROJECT_ROOT / "warehouse" / "sql" / "analytical_queries.sql")
    raw_sql = path.read_text(encoding="utf-8")

    # Split statements cleanly while preserving comment titles
    statements = [stmt.strip() for stmt in raw_sql.split(";") if stmt.strip()]
    results: list[tuple[str, list[str], list[tuple]]] = []

    conn = psycopg2.connect(
        host=settings.postgres_host,
        port=settings.postgres_port,
        dbname=settings.postgres_db,
        user=settings.postgres_user,
        password=settings.postgres_password,
    )
    try:
        with conn.cursor() as cur:
            for stmt in statements:
                lines = [ln.strip() for ln in stmt.splitlines() if ln.strip().startswith("--")]
                title = lines[0].lstrip("- ").strip() if lines else "Analytical Query"
                cur.execute(stmt)
                cols = [desc[0] for desc in cur.description] if cur.description else []
                rows = cur.fetchall() if cur.description else []
                results.append((title, cols, rows))
    finally:
        conn.close()
    return results


def main() -> None:
    parser = argparse.ArgumentParser(description="Run OmniPulse warehouse analytical queries.")
    parser.parse_args()
    configure_logging(level="INFO")
    for title, cols, rows in run_analytical_queries():
        print(f"\n=== {title} ===")
        print(" | ".join(cols))
        print("-" * 60)
        for row in rows[:10]:
            print(" | ".join(str(v) for v in row))


if __name__ == "__main__":
    main()
