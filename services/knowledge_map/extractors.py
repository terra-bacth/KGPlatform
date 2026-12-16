"""Local-only text extraction for common office and text document formats."""
from __future__ import annotations

from email import policy
from email.parser import BytesParser
from pathlib import Path
import csv
import io
import zipfile

SUPPORTED_EXTENSIONS = {
    ".pdf", ".docx", ".xlsx", ".xlsm", ".pptx", ".eml", ".txt", ".md", ".csv",
    ".html", ".htm", ".xml", ".json",
}


def extract_text(path: Path) -> str:
    """Extract text without sending source documents to an external service."""
    suffix = path.suffix.lower()
    if suffix not in SUPPORTED_EXTENSIONS:
        raise ValueError(f"Unsupported document type: {suffix or '(no extension)'}")
    if suffix == ".pdf":
        from pypdf import PdfReader
        return "\n".join(page.extract_text() or "" for page in PdfReader(str(path)).pages)
    if suffix == ".docx":
        from docx import Document
        doc = Document(str(path))
        parts = [p.text for p in doc.paragraphs]
        for table in doc.tables:
            parts.extend(" | ".join(cell.text for cell in row.cells) for row in table.rows)
        return "\n".join(parts)
    if suffix in {".xlsx", ".xlsm"}:
        from openpyxl import load_workbook
        book = load_workbook(path, read_only=True, data_only=True)
        rows = []
        for sheet in book.worksheets:
            rows.append(f"Sheet: {sheet.title}")
            rows.extend(" | ".join("" if value is None else str(value) for value in row)
                        for row in sheet.iter_rows(values_only=True))
        book.close()
        return "\n".join(rows)
    if suffix == ".pptx":
        from pptx import Presentation
        prs = Presentation(str(path))
        slides = []
        for number, slide in enumerate(prs.slides, start=1):
            parts = [shape.text for shape in slide.shapes if getattr(shape, "has_text_frame", False) and shape.text]
            slides.append(f"Slide {number}: " + "\n".join(parts))
        return "\n".join(slides)
    if suffix == ".eml":
        message = BytesParser(policy=policy.default).parsebytes(path.read_bytes())
        parts = [f"Subject: {message.get('subject', '')}", f"From: {message.get('from', '')}",
                 f"To: {message.get('to', '')}", f"Date: {message.get('date', '')}"]
        body = message.get_body(preferencelist=("plain",))
        if body:
            parts.append(body.get_content())
        else:
            payload = message.get_payload(decode=True)
            if payload:
                parts.append(payload.decode(message.get_content_charset() or "utf-8", errors="replace"))
        return "\n".join(str(p) for p in parts if p)
    if suffix == ".csv":
        with path.open("r", encoding="utf-8-sig", errors="replace", newline="") as stream:
            return "\n".join(" | ".join(row) for row in csv.reader(stream))
    raw = path.read_text(encoding="utf-8", errors="replace")
    if suffix in {".html", ".htm"}:
        from html.parser import HTMLParser
        class TextOnly(HTMLParser):
            def __init__(self):
                super().__init__(); self.parts = []
            def handle_data(self, data):
                if data.strip(): self.parts.append(data.strip())
        parser = TextOnly(); parser.feed(raw)
        return "\n".join(parser.parts)
    return raw
