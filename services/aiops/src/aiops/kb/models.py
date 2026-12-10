"""Knowledge-base records (task 06.03): a document's front matter, a loaded document, its chunks, a
search hit and an ingest run. docs/architecture/ai-kb.md."""

from datetime import datetime
from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Field, StringConstraints

DocType = Literal["runbook", "architecture", "reference"]
DocId = Annotated[str, StringConstraints(pattern=r"^[a-z0-9][a-z0-9._-]{0,127}$")]
Tag = Annotated[str, StringConstraints(pattern=r"^[a-z0-9][a-z0-9-]{0,39}$")]


class _Frozen(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class DocMeta(_Frozen):
    """A document's front matter (or its sources.yaml entry)."""

    doc_id: DocId
    title: Annotated[str, StringConstraints(min_length=1, max_length=200)]
    type: DocType
    tags: list[Tag] = Field(default_factory=list, max_length=20)
    version: Annotated[int, Field(ge=1)] = 1


class SourceDoc(_Frozen):
    """A loaded document: its metadata, where it came from and its markdown body.

    path is repository-relative ("kb/runbooks/kafka-lag.md"; "<file>#<heading>" for a section of a
    file), or "inline:<doc_id>" for a document sent in an ingest request.
    """

    meta: DocMeta
    path: str
    text: str


class Chunk(_Frozen):
    """One piece of a document. content_hash is the SHA-256 of embed_text, so a chunk is
    re-embedded exactly when the text its vector was computed from changes."""

    doc_id: str
    chunk_index: int
    section: str
    content: str
    embed_text: str
    content_hash: str

    def metadata(self, doc: SourceDoc) -> dict[str, Any]:
        """The chunk's metadata (task 06.03 §4), as the retriever returns it."""
        return {
            "doc_id": self.doc_id,
            "title": doc.meta.title,
            "path": doc.path,
            "version": doc.meta.version,
            "section": self.section,
            "chunk_index": self.chunk_index,
            "type": doc.meta.type,
            "tags": list(doc.meta.tags),
            "content_hash": self.content_hash,
        }


class DocumentRow(_Frozen):
    """A kb_documents row, less updated_at. content_hash is the SHA-256 of the body."""

    doc_id: str
    title: str
    source_path: str
    version: int
    content_hash: str
    doc_type: DocType
    tags: tuple[str, ...]


class KBFilter(_Frozen):
    """Retrieval filters: every one given must hold (tags: the document has all of them)."""

    type: DocType | None = None
    tags: list[Tag] = Field(default_factory=list, max_length=20)
    doc_id: DocId | None = None


class Hit(_Frozen):
    """A retrieved chunk with its document's metadata; score is its rank score (cosine similarity from a
    store, the fused score in (0, 1] from PgVectorRetriever)."""

    doc_id: str
    title: str
    path: str
    type: DocType
    tags: tuple[str, ...]
    version: int
    section: str
    chunk_index: int
    content: str
    content_hash: str
    score: float


class IngestRun(BaseModel):
    """A kb_ingest_runs row: what one ingest did."""

    id: str
    source: str
    status: Literal["completed", "failed"] = "completed"
    docs_seen: int = 0
    docs_written: int = 0
    docs_deleted: int = 0
    chunks_inserted: int = 0
    chunks_updated: int = 0
    chunks_unchanged: int = 0
    chunks_deleted: int = 0
    error: str | None = None
    started_at: datetime
    finished_at: datetime | None = None
