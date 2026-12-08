"""Alembic environment for the aiops database (task 06.01).

The URL is config.attributes["db_url"] when a caller (a test) sets it, else AI_DB_URL. Migrations
are plain SQL (op.execute); the vector extension is created by the Compose init script as a
superuser (deploy/docker/postgres-init), and each migration only checks for it.
"""

import os

from alembic import context
from sqlalchemy import create_engine

from aiops.core.config import Settings


def _url() -> str:
    url = context.config.attributes.get("db_url")
    if not url:
        secret = Settings.load(os.environ).db_url
        if secret is None:
            raise SystemExit("AI_DB_URL is not set")
        url = secret.get_secret_value()
    # SQLAlchemy needs the driver named: psycopg 3.
    for prefix in ("postgresql://", "postgres://"):
        if url.startswith(prefix):
            return "postgresql+psycopg://" + url[len(prefix) :]
    return str(url)


def run() -> None:
    engine = create_engine(_url())
    with engine.connect() as conn:
        context.configure(connection=conn, transaction_per_migration=True)
        with context.begin_transaction():
            context.run_migrations()
    engine.dispose()


run()
