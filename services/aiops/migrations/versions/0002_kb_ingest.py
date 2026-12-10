"""0002_kb_ingest (task 06.03): what idempotent ingestion and hybrid retrieval need.

- kb_documents.doc_type: the front matter's type (runbook, architecture, reference), a filter.
- kb_chunks.content_hash: SHA-256 of the text a chunk's vector was computed from; ingestion
  re-embeds a chunk only when it changes.
- kb_chunks.tsv: the lexical ranking's tsvector, generated and GIN-indexed: title (weight A) and
  section (B) count for more than the text (D).
- kb_ingest_runs: one row per ingest, with its counts.

Revision ID: 0002
Revises: 0001
"""

from alembic import op

revision = "0002"
down_revision = "0001"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute(
        """
        ALTER TABLE kb_documents ADD COLUMN doc_type text NOT NULL DEFAULT 'reference'
          CHECK (doc_type IN ('runbook', 'architecture', 'reference'))
        """
    )
    op.execute("ALTER TABLE kb_chunks ADD COLUMN content_hash text NOT NULL DEFAULT ''")
    op.execute(
        """
        ALTER TABLE kb_chunks ADD COLUMN tsv tsvector GENERATED ALWAYS AS (
          setweight(to_tsvector('english', coalesce(metadata->>'title', '')), 'A')
          || setweight(to_tsvector('english', section), 'B')
          || setweight(to_tsvector('english', content), 'D')
        ) STORED
        """
    )
    op.execute("CREATE INDEX ix_kb_chunks_tsv ON kb_chunks USING gin (tsv)")
    op.execute(
        """
        CREATE TABLE kb_ingest_runs (
          id               text PRIMARY KEY,
          source           text NOT NULL,
          status           text NOT NULL CHECK (status IN ('completed', 'failed')),
          docs_seen        integer NOT NULL DEFAULT 0,
          docs_written     integer NOT NULL DEFAULT 0,
          docs_deleted     integer NOT NULL DEFAULT 0,
          chunks_inserted  integer NOT NULL DEFAULT 0,
          chunks_updated   integer NOT NULL DEFAULT 0,
          chunks_unchanged integer NOT NULL DEFAULT 0,
          chunks_deleted   integer NOT NULL DEFAULT 0,
          error            text,
          started_at       timestamptz NOT NULL,
          finished_at      timestamptz
        )
        """
    )
    op.execute("CREATE INDEX ix_kb_ingest_runs_started ON kb_ingest_runs (started_at DESC)")


def downgrade() -> None:
    op.execute("DROP TABLE kb_ingest_runs")
    op.execute("DROP INDEX ix_kb_chunks_tsv")
    op.execute("ALTER TABLE kb_chunks DROP COLUMN tsv, DROP COLUMN content_hash")
    op.execute("ALTER TABLE kb_documents DROP COLUMN doc_type")
