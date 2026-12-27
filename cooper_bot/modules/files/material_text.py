"""Bounded text extraction for the searchable public material catalog."""
from __future__ import annotations

from pathlib import Path
import posixpath
import re
import unicodedata
from xml.etree import ElementTree as ET
from zipfile import BadZipFile, ZipFile

import numpy as np

from cooper_bot.modules.files.legacy_ppt import read_ppt_slides


SUFFIXES = {".pdf", ".doc", ".docx", ".ppt", ".pptx", ".txt", ".md"}
_MAX_SECTION_CHARS = 2400
_MAX_XML_BYTES = 4 * 1024 * 1024
_SLIDE_PART = re.compile(r"ppt/slides/slide(\d+)\.xml")
_WORD_P = "{http://schemas.openxmlformats.org/wordprocessingml/2006/main}p"
_WORD_T = "{http://schemas.openxmlformats.org/wordprocessingml/2006/main}t"
_SLIDE_T = "{http://schemas.openxmlformats.org/drawingml/2006/main}t"
_SLIDE_ID = "{http://schemas.openxmlformats.org/presentationml/2006/main}sldId"
_REL_ID = "{http://schemas.openxmlformats.org/officeDocument/2006/relationships}id"


def clean(text: str) -> str:
    normalized = unicodedata.normalize("NFKC", text)
    return " ".join(re.sub(r"[\x00-\x08\x0e-\x1f]", " ", normalized).split())


def compact(text: str) -> str:
    return "".join(char for char in clean(text).casefold() if char.isalnum())


def _positions(total: int, head: int = 12) -> list[int]:
    if total <= head + 4:
        return list(range(total))
    return sorted(set(range(head)) | {total * i // 4 for i in (1, 2, 3)} | {total - 1})


def _pdf_sections(path: Path, get_ocr) -> list[tuple[str, str]]:
    try:
        import fitz
    except ImportError:
        return []

    sections = []
    ocr_attempts = 0
    with fitz.open(path) as document:
        for index in _positions(document.page_count):
            page = document.load_page(index)
            text = clean(page.get_text("text"))
            if len(compact(text)) < 24 and ocr_attempts < 3:
                ocr_attempts += 1
                try:
                    engine = get_ocr()
                    if engine is not None:
                        scale = min(2.0, 1600 / max(page.rect.width, page.rect.height, 1))
                        pixmap = page.get_pixmap(matrix=fitz.Matrix(scale, scale), colorspace=fitz.csRGB, alpha=False)
                        pixels = np.frombuffer(pixmap.samples, dtype=np.uint8).reshape(pixmap.height, pixmap.width, 3)
                        lines, _ = engine(pixels)
                        recognized = clean(" ".join(str(line[1]) for line in (lines or []) if len(line) > 1))
                        if len(compact(recognized)) > len(compact(text)):
                            text = recognized
                except (OSError, RuntimeError, ValueError):
                    # Keep the text layer if this page cannot be rasterized or recognized.
                    pass
            if text:
                sections.append((f"第 {index + 1} 页", text[:_MAX_SECTION_CHARS]))
    return sections


def _xml(archive: ZipFile, name: str) -> ET.Element:
    with archive.open(name) as entry:
        data = entry.read(_MAX_XML_BYTES + 1)
    if len(data) > _MAX_XML_BYTES:
        raise ValueError("Office XML exceeds extraction limit")
    return ET.fromstring(data)


def _slide_parts(archive: ZipFile) -> list[tuple[str, str]]:
    try:
        presentation = _xml(archive, "ppt/presentation.xml")
        relationships = _xml(archive, "ppt/_rels/presentation.xml.rels")
        targets = {
            part.get("Id"): posixpath.normpath(posixpath.join("ppt", part.get("Target", "")))
            for part in relationships
            if part.get("TargetMode") != "External"
        }
        return [
            (f"第 {index} 张", target)
            for index, slide in enumerate(presentation.iter(_SLIDE_ID), 1)
            if _SLIDE_PART.fullmatch(target := targets.get(slide.get(_REL_ID), ""))
        ]
    except (ET.ParseError, KeyError, ValueError):
        numbered = [(_SLIDE_PART.fullmatch(name), name) for name in archive.namelist()]
        parts = sorted((int(match.group(1)), name) for match, name in numbered if match)
        return [(f"幻灯片文件 {number}", name) for number, name in parts]


def _word_sections(paragraphs) -> list[tuple[str, str]]:
    sections = []
    chunk = []
    length = 0
    for paragraph in paragraphs:
        text = clean(paragraph)[:_MAX_SECTION_CHARS]
        if not text:
            continue
        if chunk and length + len(text) > _MAX_SECTION_CHARS:
            sections.append((f"正文片段 {len(sections) + 1}", " ".join(chunk)))
            chunk, length = [], 0
            if len(sections) >= 16:
                return sections
        chunk.append(text)
        length += len(text) + 1
    if chunk:
        sections.append((f"正文片段 {len(sections) + 1}", " ".join(chunk)))
    return sections


def extract_sections(path: Path, *, get_ocr, read_legacy_doc, read_pdf) -> list[tuple[str, str]]:
    suffix = path.suffix.lower()
    if suffix == ".pdf":
        try:
            sections = _pdf_sections(path, get_ocr)
            if sections:
                return sections
        except (OSError, RuntimeError, ValueError):
            pass
        text = clean(read_pdf(path, max_pages=8, max_chars=12000))
        return _word_sections([text[i:i + _MAX_SECTION_CHARS] for i in range(0, len(text), _MAX_SECTION_CHARS)])
    if suffix == ".ppt":
        slides = read_ppt_slides(path)
        return [(f"第 {index + 1} 张", text[:_MAX_SECTION_CHARS])
                for index in _positions(len(slides)) if (text := clean(slides[index]))]
    if suffix == ".doc":
        text = clean(read_legacy_doc(path, max_chars=12000))
        return _word_sections([text[i:i + _MAX_SECTION_CHARS] for i in range(0, len(text), _MAX_SECTION_CHARS)])
    if suffix in (".txt", ".md"):
        with path.open("rb") as stream:
            data = stream.read(160000)
        try:
            text = data.decode("utf-8-sig")
        except UnicodeDecodeError:
            text = data.decode("gb18030", errors="replace")
        return _word_sections(text.splitlines())
    if suffix not in (".docx", ".pptx"):
        return []
    try:
        with ZipFile(path) as archive:
            if suffix == ".docx":
                document = _xml(archive, "word/document.xml")
                return _word_sections("".join(node.text or "" for node in p.iter(_WORD_T)) for p in document.iter(_WORD_P))
            slides = _slide_parts(archive)
            sections = []
            for position in _positions(len(slides)):
                label, part = slides[position]
                try:
                    text = clean(" ".join(node.text or "" for node in _xml(archive, part).iter(_SLIDE_T)))
                except (ET.ParseError, KeyError, ValueError):
                    continue
                if text:
                    sections.append((label, text[:_MAX_SECTION_CHARS]))
            return sections
    except (BadZipFile, ET.ParseError, KeyError, ValueError, OSError):
        return []
