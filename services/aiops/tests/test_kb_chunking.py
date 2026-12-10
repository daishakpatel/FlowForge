"""Chunking and corpus loading (task 06.03 §8): front matter, heading-aware splitting, size bounds,
overlap, complete metadata, the sources manifest and path confinement."""

import itertools
from pathlib import Path

import pytest

from aiops.core.errors import InvalidDocumentError
from aiops.kb.chunking import CHUNK_OVERLAP, CHUNK_SIZE, chunk_document, embed_text, parse_document
from aiops.kb.ingest import load_corpus, load_paths
from aiops.kb.models import DocMeta, SourceDoc

FRONT = "---\ndoc_id: note-a\ntitle: Note A\ntype: runbook\ntags: [kafka, lag]\nversion: 2\n---\n"


def _doc(body: str, doc_id: str = "note-a") -> SourceDoc:
    meta = DocMeta(doc_id=doc_id, title="Note A", type="runbook", tags=["kafka"], version=1)
    return SourceDoc(meta=meta, path=f"kb/{doc_id}.md", text=body)


def test_front_matter_is_parsed_and_stripped() -> None:
    doc = parse_document(FRONT + "# Note A\n\nbody\n", "kb/a.md")
    assert doc.meta == DocMeta(doc_id="note-a", title="Note A", type="runbook", tags=["kafka", "lag"], version=2)
    assert doc.text == "# Note A\n\nbody\n"
    assert doc.path == "kb/a.md"


def test_crlf_files_and_front_matter_at_the_end_are_accepted() -> None:
    crlf = parse_document((FRONT + "# Note A\n\nbody\n").replace("\n", "\r\n"), "kb/a.md")
    assert (crlf.meta.doc_id, crlf.text) == ("note-a", "# Note A\n\nbody\n")
    assert parse_document(FRONT.rstrip("\n"), "kb/a.md").text == ""


@pytest.mark.parametrize(
    ("text", "problem"),
    [
        ("# no front matter\n", "front matter"),
        ("---\ndoc_id: a\n# never closed\n", "front matter"),
        ("---\n- a list\n---\nbody", "front matter"),
        ("---\ndoc_id: Bad ID\ntitle: t\ntype: runbook\n---\nbody", "doc_id"),
        ("---\ndoc_id: a\ntitle: t\ntype: novel\n---\nbody", "type"),
        ("---\ndoc_id: a\ntitle: t\ntype: runbook\nextra: 1\n---\nbody", "extra"),
        ("---\ndoc_id: a\ntitle: t\ntype: runbook\ntags: [Not OK]\n---\nbody", "tags"),
        ("---\n: : :\n---\nbody", "front matter"),
    ],
)
def test_invalid_front_matter_names_the_file_and_the_problem(text: str, problem: str) -> None:
    with pytest.raises(InvalidDocumentError, match=r"kb/bad\.md") as e:
        parse_document(text, "kb/bad.md")
    assert problem in str(e.value)


@pytest.mark.parametrize(
    ("body", "sections"),
    [
        ("intro only\n", [""]),
        ("# Title\nintro\n", ["Title"]),
        ("# Title\nintro\n## Symptoms\ns\n## Mitigation\nm\n", ["Title", "Symptoms", "Mitigation"]),
        ("# T\n## Diagnosis\nd\n### Kafka\nk\n", ["Diagnosis", "Diagnosis > Kafka"]),
        ("## Only h2\nx\n", ["Only h2"]),
        # A '#' line inside a code fence is content, not a heading.
        ("# T\n## Steps\n```bash\n# a comment\nls\n```\n", ["Steps"]),
    ],
)
def test_chunks_follow_headings(body: str, sections: list[str]) -> None:
    chunks = chunk_document(_doc(body))
    assert [c.section for c in chunks] == sections
    assert [c.chunk_index for c in chunks] == list(range(len(chunks)))


def test_heading_text_stays_in_the_chunk() -> None:
    [_, chunk] = chunk_document(_doc("# T\nintro\n## Mitigation\nrestart the worker\n"))
    assert chunk.content == "## Mitigation\nrestart the worker"


def test_long_sections_are_split_within_bounds_with_overlap() -> None:
    words = " ".join(f"w{i}" for i in range(600))
    chunks = chunk_document(_doc(f"## Big\n{words}\n"))
    assert len(chunks) > 2
    assert all(len(c.content) <= CHUNK_SIZE for c in chunks)
    assert all(c.section == "Big" for c in chunks)
    for a, b in itertools.pairwise(chunks):
        last_a = int(a.content.split()[-1][1:])
        first_b = int(b.content.split()[0][1:])
        assert first_b <= last_a, "consecutive chunks overlap"
        overlap = " ".join(f"w{i}" for i in range(first_b, last_a + 1))
        assert 0 < len(overlap) <= CHUNK_OVERLAP


def test_chunk_metadata_is_complete_and_hash_covers_the_embedded_text() -> None:
    doc = parse_document(FRONT + "# Note A\nintro\n## Steps\ndo it\n", "kb/a.md")
    chunks = chunk_document(doc)
    meta = chunks[1].metadata(doc)
    assert meta == {
        "doc_id": "note-a",
        "title": "Note A",
        "path": "kb/a.md",
        "version": 2,
        "section": "Steps",
        "chunk_index": 1,
        "type": "runbook",
        "tags": ["kafka", "lag"],
        "content_hash": chunks[1].content_hash,
    }
    assert chunks[1].embed_text == embed_text("Note A", "Steps", "## Steps\ndo it")
    retitled = SourceDoc(meta=doc.meta.model_copy(update={"title": "Other"}), path=doc.path, text=doc.text)
    assert chunk_document(retitled)[1].content_hash != chunks[1].content_hash, "a title change re-embeds"
    retagged = SourceDoc(meta=doc.meta.model_copy(update={"tags": ["x"]}), path=doc.path, text=doc.text)
    assert chunk_document(retagged)[1].content_hash == chunks[1].content_hash, "tags are not embedded"


def test_an_empty_document_has_no_chunks() -> None:
    assert chunk_document(_doc("")) == []
    assert chunk_document(_doc("\n\n  \n")) == []


def _write(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)


def test_corpus_loads_front_matter_files_and_manifest_links(tmp_path: Path) -> None:
    _write(tmp_path / "kb" / "runbooks" / "a.md", FRONT + "# A\nbody\n")
    _write(tmp_path / "kb" / "README.md", "# About the corpus: README.md needs no front matter\n")
    _write(tmp_path / "docs" / "arch" / "one.md", "# One Title\ntext\n")
    _write(tmp_path / "docs" / "arch" / "two.md", "```bash\n# a comment, not a title\n```\n#\nnot a title either\n")
    _write(tmp_path / "docs" / "arch" / "three.md", "# Left out by exclude\n")
    _write(tmp_path / "spec.md", "# Spec\n## 1. Intro\ni\n## 4. Errors\n| a | b |\n### 4.1 More\nm\n## 5. Next\nn\n")
    _write(
        tmp_path / "kb" / "sources.yaml",
        """
- glob: ../docs/arch/*.md
  exclude: [../docs/arch/three.md]
  doc_id_prefix: arch-
  type: architecture
  tags: [architecture]
- path: ../spec.md
  section: "4. Errors"
  doc_id: ref-errors
  title: Error catalog
  type: reference
  tags: [errors]
  version: 3
""",
    )
    docs = {d.meta.doc_id: d for d in load_corpus(tmp_path / "kb")}
    assert sorted(docs) == ["arch-one", "arch-two", "note-a", "ref-errors"]
    assert docs["note-a"].path == "kb/runbooks/a.md"
    assert docs["arch-one"].path == "docs/arch/one.md"
    assert docs["arch-one"].meta.title == "One Title"
    assert docs["arch-two"].meta.title == "two"
    assert docs["ref-errors"].text == "## 4. Errors\n| a | b |\n### 4.1 More\nm\n"
    assert docs["ref-errors"].meta.version == 3
    assert docs["ref-errors"].path == "spec.md#4. Errors"


@pytest.mark.parametrize(
    ("manifest", "problem"),
    [
        ("- path: ../../outside.md\n  doc_id: x\n  type: reference\n", "outside"),
        ("- path: ../spec.md\n  section: nope\n  doc_id: x\n  type: reference\n", "nope"),
        ("- path: ../missing.md\n  doc_id: x\n  type: reference\n", "missing"),
        ("- glob: ../*.md\n  type: reference\n", "doc_id_prefix"),
        ("- {path: ../spec.md, doc_id: x, type: reference, colour: red}\n", "colour"),
        ("- glob: ../nothing/*.md\n  doc_id_prefix: n-\n  type: reference\n", "matches no file"),
        ("- path: ../spec.md\n   doc_id: x\n  type: [reference\n", "not valid YAML"),
        (
            "- {path: ../spec.md, doc_id: x, type: reference, exclude: [../spec.md]}\n",
            "only a glob entry takes exclude",
        ),
    ],
)
def test_manifest_problems_are_reported(tmp_path: Path, manifest: str, problem: str) -> None:
    _write(tmp_path / "repo" / "spec.md", "# Spec\n")
    _write(tmp_path / "outside.md", "# Outside\n")
    _write(tmp_path / "repo" / "kb" / "sources.yaml", manifest)
    with pytest.raises(InvalidDocumentError, match=problem):
        load_corpus(tmp_path / "repo" / "kb")


def test_a_missing_corpus_directory_is_an_error(tmp_path: Path) -> None:
    with pytest.raises(InvalidDocumentError, match="not a directory"):
        load_corpus(tmp_path / "typo")


def test_duplicate_doc_ids_are_refused(tmp_path: Path) -> None:
    _write(tmp_path / "kb" / "a.md", FRONT + "a\n")
    _write(tmp_path / "kb" / "b.md", FRONT + "b\n")
    with pytest.raises(InvalidDocumentError, match="note-a"):
        load_corpus(tmp_path / "kb")


@pytest.mark.parametrize("bad", ["../x.md", "/etc/passwd", "runbooks/../../x.md", "missing.md"])
def test_paths_must_be_files_inside_the_corpus(tmp_path: Path, bad: str) -> None:
    _write(tmp_path / "x.md", FRONT + "x\n")
    _write(tmp_path / "kb" / "runbooks" / "a.md", FRONT + "a\n")
    with pytest.raises(InvalidDocumentError):
        load_paths(tmp_path / "kb", [bad])


def test_paths_load_files_and_directories(tmp_path: Path) -> None:
    _write(tmp_path / "kb" / "runbooks" / "a.md", FRONT + "a\n")
    _write(tmp_path / "kb" / "runbooks" / "b.md", FRONT.replace("note-a", "note-b") + "b\n")
    assert [d.meta.doc_id for d in load_paths(tmp_path / "kb", ["runbooks"])] == ["note-a", "note-b"]
    assert [d.path for d in load_paths(tmp_path / "kb", ["runbooks/b.md"])] == ["kb/runbooks/b.md"]


def test_a_file_that_is_not_utf8_is_an_invalid_document(tmp_path: Path) -> None:
    (tmp_path / "kb").mkdir()
    (tmp_path / "kb" / "a.md").write_bytes(FRONT.encode() + "caf\xe9\n".encode("latin-1"))
    with pytest.raises(InvalidDocumentError, match="UTF-8"):
        load_corpus(tmp_path / "kb")


def test_overlapping_paths_load_each_file_once(tmp_path: Path) -> None:
    _write(tmp_path / "kb" / "runbooks" / "a.md", FRONT + "a\n")
    docs = load_paths(tmp_path / "kb", ["runbooks", "runbooks/a.md", "./runbooks/a.md"])
    assert [d.meta.doc_id for d in docs] == ["note-a"]
