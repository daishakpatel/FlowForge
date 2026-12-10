"""Parsing and chunking (task 06.03): front matter, then markdown headings, then size.

A document splits at its #, ## and ### headings (a '#' line inside a code fence is content); each
section then splits into pieces of at most CHUNK_SIZE characters, CHUNK_OVERLAP apart, preferring
paragraph, then line, then word boundaries. A chunk keeps its heading line. Its section is the
heading path below the title ("Diagnosis > Kafka"), the title for text before the first ##, or ""
for text before any heading.
"""

import hashlib
import re
from typing import Any

import yaml
from langchain_text_splitters import RecursiveCharacterTextSplitter
from pydantic import ValidationError

from aiops.core.errors import InvalidDocumentError
from aiops.kb.models import Chunk, DocMeta, SourceDoc

CHUNK_SIZE = 800
CHUNK_OVERLAP = 100

_HEADING = re.compile(r"^(#{1,3})[ \t]+(.+?)[ \t#]*$")
FENCE = re.compile(r"^[ \t]*(```|~~~)")
_SIZE = RecursiveCharacterTextSplitter(chunk_size=CHUNK_SIZE, chunk_overlap=CHUNK_OVERLAP)


def sha256(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


def embed_text(title: str, section: str, content: str) -> str:
    """What a chunk's vector is computed from: the title and section help a bag-of-words
    embedding match a chunk whose own text does not repeat them."""
    return f"{title}\n{section}\n{content}"


def parse_document(text: str, path: str) -> SourceDoc:
    """A markdown file with YAML front matter (doc_id, title, type, tags, version)."""
    text = text.replace("\r\n", "\n")
    if not text.startswith("---\n"):
        raise InvalidDocumentError(f"{path}: no front matter (the file must start with a --- line)")
    end = text.find("\n---\n", 3)
    if end < 0 and text.endswith("\n---"):
        end = len(text) - 4
    if end < 0:
        raise InvalidDocumentError(f"{path}: the front matter has no closing --- line")
    try:
        raw: Any = yaml.safe_load(text[4:end])
    except yaml.YAMLError as e:
        raise InvalidDocumentError(f"{path}: the front matter is not YAML: {e}") from None
    if not isinstance(raw, dict):
        raise InvalidDocumentError(f"{path}: the front matter must be a YAML mapping")
    return SourceDoc(meta=parse_meta(raw, path), path=path, text=text[end + 5 :])


def parse_meta(raw: dict[str, Any], where: str, kind: str = "front matter") -> DocMeta:
    try:
        return DocMeta.model_validate(raw)
    except ValidationError as e:
        problems = "; ".join(f"{'.'.join(str(p) for p in err['loc'])}: {err['msg']}" for err in e.errors())
        raise InvalidDocumentError(f"{where}: invalid {kind}: {problems}") from None


def _has_body(lines: list[str]) -> bool:
    return any(line.strip() and not _HEADING.match(line) for line in lines)


def split_sections(text: str) -> list[tuple[str, str]]:
    """(section, text) per heading, the text exactly as written. LangChain's
    MarkdownHeaderTextSplitter is not used: it drops blank lines and indentation, which breaks
    code blocks and paragraph boundaries. A part with nothing but headings is dropped."""
    parts: list[tuple[str, str]] = []
    headers: dict[int, str] = {}
    section, fenced = "", False
    lines: list[str] = []

    def flush() -> None:
        body = "\n".join(lines).strip("\n")
        if _has_body(lines):
            parts.append((section, body))

    for line in text.splitlines():
        if FENCE.match(line):
            fenced = not fenced
        m = None if fenced else _HEADING.match(line)
        if m:
            flush()
            level = len(m.group(1))
            headers = {lv: h for lv, h in headers.items() if lv < level} | {level: m.group(2)}
            section = " > ".join(headers[lv] for lv in (2, 3) if lv in headers) or headers.get(1, "")
            lines = []
        lines.append(line)
    flush()
    return parts


def chunk_document(doc: SourceDoc) -> list[Chunk]:
    """The document's chunks, numbered from 0 in reading order."""
    chunks: list[Chunk] = []
    for section, part in split_sections(doc.text):
        for content in _SIZE.split_text(part):
            if not _has_body(content.splitlines()):
                continue
            text = embed_text(doc.meta.title, section, content)
            chunks.append(
                Chunk(
                    doc_id=doc.meta.doc_id,
                    chunk_index=len(chunks),
                    section=section,
                    content=content,
                    embed_text=text,
                    content_hash=sha256(text),
                )
            )
    return chunks
