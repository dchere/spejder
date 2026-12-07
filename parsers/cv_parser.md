# spejder.parsers.cv_parser

Accepted scenarios: [ADR-0006](../docs/adr/0006-self-introduction-and-reflection.md) (S8: profile CV location may be plain text or PDF; PDF uses extractable text layer only — no OCR, no invented CV body; missing PDF tooling on an existing `.pdf` is a distinct `ImportError`, not silent empty — Self-introduction prepare maps that to Empty B / Failure B); [ADR-0011](../docs/adr/0011-profile-path-validity-ownership-and-cues.md) (shared CV load is file-only; directory path unusable — no merge-all folder corpus).

**Purpose:**
Load CV corpus text for Self-introduction and other callers that share the profile CV location (`default_cv_path`).

**API:**
- `load_cv_text(cv_path, max_chars=40000)` — single readable text/PDF **file** only (not a directory)

**Behavior:**
- Plain text / `.md` / `.rst` / `.eml` **file**: UTF-8 read as before.
- `.pdf` file: extract the PDF text layer via `pypdf` (`PdfReader` / `extract_text`). Same role as plain-text CV for callers — readable person corpus, not raw PDF structure.
- Empty, scanned, or image-only PDF (no usable text layer) **after** `pypdf` imports: return `""`. Do **not** invent CV wording. Do **not** run OCR.
- Missing `pypdf` when loading an existing `.pdf`: raise `ImportError` (do **not** treat as empty CV / scanned PDF). Self-introduction prepare catches that signal and applies the Have gate (continue + tooling cue, or refuse with tooling cue) — ADR-0006 S8 Empty B / Failure B. Absent/non-file `.pdf` path never reaches extract and stays Empty A / Failure A.
- Directory path: return `""` (unusable; no multi-file merge). Missing path / unreadable file: return `""`.

**Dependencies:**
- `pypdf` (listed in `spejder/requirements.txt`) — required for `.pdf` CV paths
