"""Ingestion (task 06.03): load the corpus, chunk, embed what changed, upsert, prune.

    python -m aiops.kb.ingest --path kb/      (AI_DB_URL and the AI_* provider settings)

The corpus is a directory (kb/): its *.md files with front matter (README.md excepted) and the
documents its sources.yaml links from elsewhere in the repository, so they are not copied. A
document's path is relative to the corpus directory's parent (the repository root for kb/).

Ingest is idempotent: a chunk is re-embedded only when its content_hash changes, a document row is
rewritten only when its metadata or body changes, and a full sync (prune) deletes the documents
no longer in the corpus. Every run is logged in kb_ingest_runs.
"""

import argparse
import asyncio
import logging
import os
import re
import sys
from collections.abc import Iterable, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import yaml
from psycopg_pool import AsyncConnectionPool
from pydantic import BaseModel, ConfigDict, ValidationError, model_validator

from aiops.core.config import Settings
from aiops.core.errors import AiopsError, DimensionMismatchError, InvalidDocumentError
from aiops.core.ids import new_id
from aiops.core.logging import configure_logging
from aiops.kb.chunking import FENCE, chunk_document, parse_document, parse_meta, sha256
from aiops.kb.models import DocType, DocumentRow, IngestRun, SourceDoc, Tag
from aiops.kb.store import KBStore, PGKBStore
from aiops.providers.base import EmbeddingProvider
from aiops.providers.factory import build_providers

MANIFEST = "sources.yaml"
MAX_FILE_BYTES = 1 << 20
EMBED_BATCH = 64
_log = logging.getLogger("aiops.kb")


class _Source(BaseModel):
    """A sources.yaml entry: one file (path, optionally one section of it) or a glob of files."""

    model_config = ConfigDict(extra="forbid")

    path: str | None = None
    glob: str | None = None
    exclude: list[str] = []
    """Files a glob entry leaves out, relative to sources.yaml like the glob."""
    section: str | None = None
    doc_id: str | None = None
    doc_id_prefix: str | None = None
    title: str | None = None
    type: DocType
    tags: list[Tag] = []
    version: int = 1

    @model_validator(mode="after")
    def _shape(self) -> "_Source":
        if (self.path is None) == (self.glob is None):
            raise ValueError("give exactly one of path and glob")
        if self.path is not None and self.doc_id is None:
            raise ValueError("a path entry needs doc_id")
        if self.glob is not None and (self.doc_id_prefix is None or self.section is not None):
            raise ValueError("a glob entry needs doc_id_prefix and takes no section")
        if self.exclude and self.glob is None:
            raise ValueError("only a glob entry takes exclude")
        return self


def _read(file: Path, where: str) -> str:
    if not file.is_file():
        raise InvalidDocumentError(f"{where}: {file.name} is missing or not a file")
    if file.stat().st_size > MAX_FILE_BYTES:
        raise InvalidDocumentError(f"{where}: {file.name} is over {MAX_FILE_BYTES} bytes")
    try:
        return file.read_text(encoding="utf-8")
    except UnicodeDecodeError as e:
        raise InvalidDocumentError(f"{where}: {file.name} is not UTF-8 text ({e.reason} at byte {e.start})") from None


def _inside(base: Path, target: Path, where: str) -> Path:
    resolved = target.resolve()
    if not resolved.is_relative_to(base):
        raise InvalidDocumentError(f"{where}: {target} is outside {base}")
    return resolved


def _markdown_files(directory: Path, base: Path) -> list[Path]:
    return [_inside(base, f, str(f)) for f in sorted(directory.rglob("*.md")) if f.name != "README.md"]


def _section(text: str, heading: str, where: str) -> str:
    """The section of text under the heading whose text is heading, up to the next heading of
    the same or a higher level (headings in code fences do not count)."""
    out: list[str] = []
    level, fenced = 0, False
    for line in text.splitlines():
        if line.lstrip().startswith(("```", "~~~")):
            fenced = not fenced
        m = None if fenced else re.match(r"^(#{1,6})\s+(.*?)\s*$", line)
        if level and m and len(m.group(1)) <= level:
            break
        if not level and m and m.group(2) == heading:
            level = len(m.group(1))
        if level:
            out.append(line)
    if not out:
        raise InvalidDocumentError(f"{where}: no heading {heading!r}")
    return "\n".join(out) + "\n"


def _first_heading(text: str) -> str | None:
    """The first # heading outside a code fence."""
    fenced = False
    for line in text.splitlines():
        if FENCE.match(line):
            fenced = not fenced
        elif not fenced and (m := re.match(r"#[ \t]+(.+?)[ \t#]*$", line)):
            return m.group(1)
    return None


def _manifest(root: Path, repo: Path) -> list[SourceDoc]:
    file = root / MANIFEST
    if not file.exists():
        return []
    try:
        raw: Any = yaml.safe_load(_read(file, MANIFEST)) or []
    except yaml.YAMLError as e:
        raise InvalidDocumentError(f"{MANIFEST}: not valid YAML: {e}") from None
    if not isinstance(raw, list):
        raise InvalidDocumentError(f"{MANIFEST}: must be a YAML list of entries")
    docs: list[SourceDoc] = []
    for n, item in enumerate(raw, 1):
        where = f"{MANIFEST} entry {n}"
        try:
            src = _Source.model_validate(item)
        except ValidationError as e:
            problems = "; ".join(f"{'.'.join(str(p) for p in err['loc'])}: {err['msg']}" for err in e.errors())
            raise InvalidDocumentError(f"{where}: {problems}") from None
        meta = {"title": src.title, "type": src.type, "tags": src.tags, "version": src.version}
        if src.path is not None:
            target = _inside(repo, root / src.path, where)
            text = _read(target, where)
            rel = target.relative_to(repo).as_posix()
            if src.section is not None:
                text, rel = _section(text, src.section, where), f"{rel}#{src.section}"
            meta |= {"doc_id": src.doc_id, "title": src.title or _first_heading(text) or target.stem}
            docs.append(SourceDoc(meta=parse_meta(meta, where, "entry"), path=rel, text=text))
            continue
        skip = {(root / e).resolve() for e in src.exclude}
        matches = sorted(f for f in root.glob(src.glob or "") if f.resolve() not in skip)
        if not matches:  # e.g. docs/ not mounted: a full sync would otherwise prune what it links
            raise InvalidDocumentError(f"{where}: glob {src.glob!r} matches no file")
        for target in matches:
            target = _inside(repo, target, where)
            text = _read(target, where)
            doc_id = (src.doc_id_prefix or "") + re.sub(r"[^a-z0-9._-]", "-", target.stem.lower())
            m = meta | {"doc_id": doc_id, "title": src.title or _first_heading(text) or target.stem}
            docs.append(
                SourceDoc(meta=parse_meta(m, where, "entry"), path=target.relative_to(repo).as_posix(), text=text)
            )
    return docs


def _unique(docs: Iterable[SourceDoc]) -> list[SourceDoc]:
    by_id: dict[str, SourceDoc] = {}
    for d in docs:
        if d.meta.doc_id in by_id:
            raise InvalidDocumentError(f"doc_id {d.meta.doc_id} is used by {by_id[d.meta.doc_id].path} and {d.path}")
        by_id[d.meta.doc_id] = d
    return [by_id[k] for k in sorted(by_id)]


def load_corpus(root: Path) -> list[SourceDoc]:
    """Every document of the corpus at root, sorted by doc_id."""
    root = root.resolve()
    if not root.is_dir():
        raise InvalidDocumentError(f"the corpus {root} is not a directory")
    repo = root.parent
    files = [parse_document(_read(f, str(f)), f.relative_to(repo).as_posix()) for f in _markdown_files(root, root)]
    return _unique([*files, *_manifest(root, repo)])


def load_paths(root: Path, paths: Sequence[str]) -> list[SourceDoc]:
    """The documents at paths (files or directories) relative to the corpus root, which they may
    not leave. sources.yaml is not read: only a full sync (load_corpus) follows its links."""
    root = root.resolve()
    files: list[Path] = []
    for p in paths:
        if Path(p).is_absolute():
            raise InvalidDocumentError(f"{p}: paths are relative to the corpus directory")
        target = _inside(root, root / p, p)
        if target.is_dir():
            files += _markdown_files(target, root)
        elif target.suffix == ".md" and target.is_file():
            files.append(target)
        else:
            raise InvalidDocumentError(f"{p}: not a markdown file or a directory of the corpus")
    files = list(dict.fromkeys(f.resolve() for f in files))  # overlapping paths name a file once
    return _unique(parse_document(_read(f, str(f)), f.relative_to(root.parent).as_posix()) for f in files)


async def _embed(embedder: EmbeddingProvider, texts: Sequence[str], batch: int) -> list[list[float]]:
    vectors: list[list[float]] = []
    for i in range(0, len(texts), batch):
        vectors += await embedder.embed(texts[i : i + batch])
    if len(vectors) != len(texts) or any(len(v) != embedder.dimension for v in vectors):
        lengths = sorted({len(v) for v in vectors})
        raise DimensionMismatchError(
            f"the embedding provider returned {len(vectors)} vectors of dimension {lengths} for "
            f"{len(texts)} texts at dimension {embedder.dimension}"
        )
    return vectors


async def ingest(
    docs: Sequence[SourceDoc],
    store: KBStore,
    embedder: EmbeddingProvider,
    *,
    prune: bool,
    source: str = "api",
    batch: int = EMBED_BATCH,
) -> IngestRun:
    """Upserts docs; with prune, also deletes every file-sourced document not among them (a full
    sync). Returns the run's counts, which are also stored."""
    await store.check_dimension(embedder.dimension)
    run = IngestRun(id=new_id("kbr"), source=source, started_at=datetime.now(UTC))
    try:
        if prune and not docs:
            raise InvalidDocumentError("a full sync with no documents would delete the whole knowledge base")
        seen: set[str] = set()
        for doc in docs:  # validate everything before the first write, so a refused request changes nothing
            if doc.meta.doc_id in seen:
                raise InvalidDocumentError(f"doc_id {doc.meta.doc_id} appears twice")
            seen.add(doc.meta.doc_id)
        for doc, chunks in [(d, chunk_document(d)) for d in docs]:
            stored, hashes = await store.state(doc.meta.doc_id)
            changed = [c for c in chunks if hashes.get(c.chunk_index) != c.content_hash]
            vectors = await _embed(embedder, [c.embed_text for c in changed], batch)
            row = DocumentRow(
                doc_id=doc.meta.doc_id,
                title=doc.meta.title,
                source_path=doc.path,
                version=doc.meta.version,
                content_hash=sha256(doc.text),
                doc_type=doc.meta.type,
                tags=tuple(doc.meta.tags),
            )
            stale = sum(1 for i in hashes if i >= len(chunks))
            if row != stored or changed or stale:
                await store.write(row, list(zip(changed, vectors, strict=True)), keep=len(chunks))
                run.docs_written += 1
            run.docs_seen += 1
            run.chunks_inserted += sum(c.chunk_index not in hashes for c in changed)
            run.chunks_updated += sum(c.chunk_index in hashes for c in changed)
            run.chunks_unchanged += len(chunks) - len(changed)
            run.chunks_deleted += stale
        if prune:
            gone = {d: n for d, n in (await store.file_documents()).items() if d not in seen}
            if gone:
                await store.delete(sorted(gone))
                run.docs_deleted, run.chunks_deleted = len(gone), run.chunks_deleted + sum(gone.values())
    except Exception as e:
        run.status, run.error, run.finished_at = "failed", f"{type(e).__name__}: {e}"[:2000], datetime.now(UTC)
        try:
            await store.record_run(run)
        except Exception:  # noqa: BLE001 - the original error matters more
            _log.exception("could not record the failed ingest run", extra={"run_id": run.id})
        raise
    run.finished_at = datetime.now(UTC)
    await store.record_run(run)
    _log.info("knowledge base ingested", extra={"run": run.model_dump(mode="json", exclude={"error"})})
    return run


async def reindex(store: KBStore, embedder: EmbeddingProvider, *, batch: int = EMBED_BATCH) -> int:
    """Re-embeds every stored chunk with embedder (e.g. after a model change); returns the count."""
    await store.check_dimension(embedder.dimension)
    done, after = 0, None
    while page := await store.reindex_page(after, batch):
        vectors = await _embed(embedder, [text for _, _, text in page], batch)
        await store.set_embeddings([(d, i, v) for (d, i, _), v in zip(page, vectors, strict=True)])
        done, after = done + len(page), (page[-1][0], page[-1][1])
    _log.info("knowledge base reindexed", extra={"chunks": done})
    return done


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m aiops.kb.ingest", description="Sync the knowledge base.")
    parser.add_argument("--path", type=Path, required=True, help="the corpus directory, e.g. kb/")
    args = parser.parse_args(argv)
    try:
        settings = Settings.load(os.environ)
        configure_logging(settings.log_level)
        if settings.db_url is None:
            raise AiopsError("AI_DB_URL is required")
        dsn = settings.db_url.get_secret_value()
        _, embedder = build_providers(settings)
        docs = load_corpus(args.path)

        async def run() -> IngestRun:
            async with AsyncConnectionPool(dsn, min_size=1, max_size=2, open=False) as pool:
                return await ingest(docs, PGKBStore(pool), embedder, prune=True, source=f"cli:{args.path}")

        print(asyncio.run(run()).model_dump_json())
    except AiopsError as e:
        print(f"ingest: {e}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
