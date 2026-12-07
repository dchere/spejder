"""
cv_parser covers logic for reading CV files
"""

from __future__ import annotations

import logging
import os

logger = logging.getLogger(__name__)


def _extract_pdf_text(path: str, max_chars: int) -> str:
    """Extract the PDF text layer only (no OCR). Empty/scanned → empty string.

    ``ImportError`` from a missing ``pypdf`` propagates so the operator installs
    it; only empty/unreadable text after a successful import returns ``""``.
    """
    from pypdf import PdfReader

    try:
        reader = PdfReader(path)
        chunks: list[str] = []
        total = 0
        for page in reader.pages:
            page_text = page.extract_text() or ""
            if not page_text:
                continue
            remaining = max_chars - total
            if remaining <= 0:
                break
            chunks.append(page_text[:remaining])
            total += min(len(page_text), remaining)
        return "".join(chunks)
    except Exception:
        logger.warning("Failed to extract text from PDF: %s", path, exc_info=True)
        return ""


def load_cv_text(cv_path: str, max_chars: int = 40000) -> str:
    """Load text from a single file or a directory of text/markdown files.

    Plain-text files keep UTF-8 reading. A ``.pdf`` file uses the extractable
    text layer only (no OCR); empty/scanned PDFs yield an empty string.
    """
    path = (cv_path or "").strip()
    if not path:
        return ""

    if os.path.isfile(path):
        if path.lower().endswith(".pdf"):
            return _extract_pdf_text(path, max_chars)
        try:
            with open(path, encoding="utf-8", errors="ignore") as f:
                return f.read()[:max_chars]
        except Exception as exc:
            logger.warning(
                "Failed to read CV text file %s (%s)",
                path,
                exc.__class__.__name__,
            )
            return ""

    if os.path.isdir(path):
        chunks: list[str] = []
        total = 0
        allowed_ext = {".txt", ".md", ".rst", ".eml"}
        for root, _, files in os.walk(path):
            for name in files:
                ext = os.path.splitext(name)[1].lower()
                if ext and ext not in allowed_ext:
                    continue
                fp = os.path.join(root, name)
                try:
                    with open(fp, encoding="utf-8", errors="ignore") as f:
                        content = f.read()
                except Exception as exc:
                    logger.warning(
                        "Failed to read CV file %s (%s)",
                        fp,
                        exc.__class__.__name__,
                    )
                    continue
                if not content:
                    continue
                header = f"\n\n[CV_FILE {fp}]\n"
                part = header + content
                remaining = max_chars - total
                if remaining <= 0:
                    return "".join(chunks)
                chunks.append(part[:remaining])
                total += min(len(part), remaining)
        return "".join(chunks)

    return ""
