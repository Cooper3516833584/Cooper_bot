"""Read live slide text from PowerPoint 97–2003 files (MS-PPT §§2.1.2, 2.4.14)."""
from __future__ import annotations

from pathlib import Path
import struct


_HEADER = struct.Struct("<HHI")
_DOCUMENT = 0x03E8
_SLIDE = 0x03EE
_SLIDE_PERSIST = 0x03F3
_PERSIST_DIRECTORY = 0x1772
_USER_EDIT = 0x0FF5
_SLIDE_LIST = 0x0FF0
_TEXT_CHARS = 0x0FA0
_TEXT_BYTES = 0x0FA8
_DRAWING = {0x040C, 0xF002, 0xF003, 0xF004, 0xF00D}
_MAX_STREAM = 64 * 1024 * 1024
_MAX_SLIDES = 1024


def _record(data: bytes, start: int, limit: int) -> tuple[int, int, int, int]:
    if start < 0 or start + _HEADER.size > limit:
        raise ValueError("invalid PPT record offset")
    flags, kind, length = _HEADER.unpack_from(data, start)
    first = start + _HEADER.size
    end = first + length
    if end > limit:
        raise ValueError("invalid PPT record length")
    return kind, flags, first, end


def _children(data: bytes, start: int, end: int):
    while start < end:
        kind, flags, first, next_record = _record(data, start, end)
        yield kind, flags, first, next_record
        start = next_record


def _atom_text(data: bytes, kind: int, first: int, end: int) -> str:
    raw = data[first:min(first + 4800, end)]
    encoding = "utf-16-le" if kind == _TEXT_CHARS else "latin-1"
    return raw.decode(encoding, errors="replace").replace("\x00", " ").strip()


def _drawing_text(data: bytes, first: int, end: int, depth: int = 0):
    if depth >= 12:
        return
    for kind, flags, start, stop in _children(data, first, end):
        if kind in (_TEXT_CHARS, _TEXT_BYTES):
            yield _atom_text(data, kind, start, stop)
        elif kind in _DRAWING and (flags & 0xF) == 0xF:
            yield from _drawing_text(data, start, stop, depth + 1)


def _offsets(data: bytes, latest_edit: int) -> tuple[dict[int, int], int]:
    offsets = {}
    document = 0
    edit_offset = latest_edit
    for _ in range(512):
        if edit_offset == 0:
            return offsets, document
        kind, _, start, end = _record(data, edit_offset, len(data))
        if kind != _USER_EDIT or end - start not in (28, 32):
            raise ValueError("unsupported PPT edit record")
        if end - start == 32 and struct.unpack_from("<I", data, start + 28)[0]:
            raise ValueError("protected PPT")
        previous, directory, doc_id = struct.unpack_from("<III", data, start + 8)
        if not previous < directory < edit_offset:
            raise ValueError("invalid PPT edit order")
        document = document or doc_id
        kind, _, start, end = _record(data, directory, edit_offset)
        if kind != _PERSIST_DIRECTORY:
            raise ValueError("invalid PPT object directory")
        while start < end:
            if start + 4 > end:
                raise ValueError("invalid PPT object entry")
            entry = struct.unpack_from("<I", data, start)[0]
            first_id, count = entry & 0xFFFFF, entry >> 20
            start += 4
            if count < 1 or start + count * 4 > end or len(offsets) > 100000:
                raise ValueError("invalid PPT object count")
            for index in range(count):
                offset = struct.unpack_from("<I", data, start + 4 * index)[0]
                if previous <= offset < directory:
                    offsets.setdefault(first_id + index, offset)
            start += count * 4
        edit_offset = previous
    raise ValueError("PPT edit history exceeds extraction limit")


def _slide_text(data: bytes, latest_edit: int) -> list[str]:
    offsets, document = _offsets(data, latest_edit)
    kind, _, first, end = _record(data, offsets[document], len(data))
    if kind != _DOCUMENT:
        return []
    slides = []
    for kind, flags, start, stop in _children(data, first, end):
        if kind != _SLIDE_LIST or flags >> 4:
            continue
        for kind, _, first, end in _children(data, start, stop):
            if kind == _SLIDE_PERSIST and end - first >= 4:
                if len(slides) >= _MAX_SLIDES:
                    break
                slide_id = struct.unpack_from("<I", data, first)[0]
                slides.append((slide_id, []))
            elif kind in (_TEXT_CHARS, _TEXT_BYTES) and slides:
                slides[-1][1].append(_atom_text(data, kind, first, end))
        break

    output = []
    for slide_id, placeholders in slides:
        slide_offset = offsets.get(slide_id)
        if slide_offset is not None:
            kind, _, first, end = _record(data, slide_offset, len(data))
            if kind == _SLIDE:
                placeholders.extend(_drawing_text(data, first, end))
        output.append(" ".join(dict.fromkeys(part for part in placeholders if part))[:4800])
    return output


def read_ppt_slides(path: Path) -> list[str]:
    try:
        import olefile
    except ImportError:
        return []

    try:
        with olefile.OleFileIO(str(path)) as document:
            if document.get_size("PowerPoint Document") > _MAX_STREAM or document.get_size("Current User") > 4096:
                return []
            with document.openstream("Current User") as stream:
                header = stream.read(20)
            if len(header) != 20:
                return []
            token, latest = struct.unpack_from("<II", header, 12)
            if token != 0xE391C05F:
                return []
            with document.openstream("PowerPoint Document") as stream:
                return _slide_text(stream.read(), latest)
    except (OSError, ValueError, KeyError, IndexError, struct.error):
        return []
