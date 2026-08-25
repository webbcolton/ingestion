"""Apply SQL migrations in filename order. Idempotent — tracks what ran."""
from __future__ import annotations

from pathlib import Path

import click
import psycopg

from pipeline.config import settings

MIGRATIONS_DIR = Path(__file__).parent / "migrations"

BOOTSTRAP = """
CREATE TABLE IF NOT EXISTS schema_migrations (
    filename   text PRIMARY KEY,
    applied_at timestamptz NOT NULL DEFAULT now()
);
"""


@click.command()
@click.option("--dry-run", is_flag=True, help="List pending migrations without applying.")
def main(dry_run: bool) -> None:
    with psycopg.connect(settings.dsn, autocommit=False) as conn:
        with conn.cursor() as cur:
            cur.execute(BOOTSTRAP)
            cur.execute("SELECT filename FROM schema_migrations")
            applied = {r[0] for r in cur.fetchall()}
        conn.commit()

        pending = sorted(p for p in MIGRATIONS_DIR.glob("*.sql") if p.name not in applied)
        if not pending:
            click.echo("No pending migrations.")
            return

        for path in pending:
            if dry_run:
                click.echo(f"PENDING {path.name}")
                continue
            click.echo(f"applying {path.name} ...")
            with conn.cursor() as cur:
                cur.execute(path.read_text())
                cur.execute(
                    "INSERT INTO schema_migrations (filename) VALUES (%s)", (path.name,)
                )
            conn.commit()
            click.echo(f"  ok {path.name}")


if __name__ == "__main__":
    main()
