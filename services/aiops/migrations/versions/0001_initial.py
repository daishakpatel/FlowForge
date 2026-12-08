"""0001_initial (task 06.01): the aiops schema of 00E §13.

The embedding dimension is fixed here (384, HashEmbedding's); a provider of another dimension
needs a new migration and a reindex, and the service refuses to start until then
(check_embedding_dimension).

Revision ID: 0001
Revises:
"""

from alembic import op

revision = "0001"
down_revision = None
branch_labels = None
depends_on = None

EMBED_DIM = 384


def upgrade() -> None:
    op.execute(
        """
        DO $$ BEGIN
          IF NOT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'vector') THEN
            RAISE EXCEPTION 'the vector extension is missing: CREATE EXTENSION vector as a superuser first';
          END IF;
        END $$;
        """
    )
    op.execute(
        """
        CREATE TABLE kb_documents (
          doc_id       text PRIMARY KEY,
          title        text NOT NULL,
          source_path  text NOT NULL,
          version      integer NOT NULL DEFAULT 1,
          content_hash text NOT NULL,
          scope        text NOT NULL DEFAULT 'global',
          tags         text[] NOT NULL DEFAULT '{}',
          updated_at   timestamptz NOT NULL DEFAULT now()
        )
        """
    )
    op.execute(
        f"""
        CREATE TABLE kb_chunks (
          chunk_id  text PRIMARY KEY,
          doc_id    text NOT NULL REFERENCES kb_documents (doc_id) ON DELETE CASCADE,
          section   text NOT NULL DEFAULT '',
          chunk_idx integer NOT NULL,
          content   text NOT NULL,
          embedding vector({EMBED_DIM}) NOT NULL,
          metadata  jsonb NOT NULL DEFAULT '{{}}',
          UNIQUE (doc_id, chunk_idx)
        )
        """
    )
    op.execute("CREATE INDEX ix_kb_chunks_embedding ON kb_chunks USING hnsw (embedding vector_cosine_ops)")
    op.execute(
        """
        CREATE TABLE investigations (
          id           text PRIMARY KEY,
          request      jsonb NOT NULL,
          status       text NOT NULL DEFAULT 'pending'
                       CHECK (status IN ('pending', 'running', 'completed', 'insufficient_evidence', 'failed')),
          result       jsonb,
          evidence     jsonb,
          created_at   timestamptz NOT NULL DEFAULT now(),
          completed_at timestamptz
        )
        """
    )
    op.execute("CREATE INDEX ix_investigations_created ON investigations (created_at DESC, id DESC)")
    op.execute(
        """
        CREATE TABLE investigation_steps (
          investigation_id text NOT NULL REFERENCES investigations (id) ON DELETE CASCADE,
          step_idx         integer NOT NULL,
          node             text NOT NULL,
          detail           jsonb NOT NULL DEFAULT '{}',
          started_at       timestamptz NOT NULL DEFAULT now(),
          finished_at      timestamptz,
          PRIMARY KEY (investigation_id, step_idx)
        )
        """
    )
    op.execute(
        """
        CREATE TABLE eval_runs (
          id          text PRIMARY KEY,
          mode        text NOT NULL,
          metrics     jsonb NOT NULL DEFAULT '{}',
          passed      boolean,
          started_at  timestamptz NOT NULL DEFAULT now(),
          finished_at timestamptz
        )
        """
    )


def downgrade() -> None:
    for table in ("eval_runs", "investigation_steps", "investigations", "kb_chunks", "kb_documents"):
        op.execute(f"DROP TABLE IF EXISTS {table}")
