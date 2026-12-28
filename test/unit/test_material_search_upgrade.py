from pathlib import Path
from types import SimpleNamespace
import json
from stat import S_IFREG
import struct
from zipfile import ZipFile

import pytest

from cooper_bot.modules.files import material_search
from cooper_bot.modules.files.filesvc import FileService
from cooper_bot.modules.files.legacy_ppt import _slide_text
from cooper_bot.modules.files.material_catalog import MaterialCatalog, classify_content
from cooper_bot.modules.files.material_text import extract_sections


def extract(path):
    return extract_sections(path, get_ocr=lambda: None, read_legacy_doc=lambda *a, **k: "",
                            read_pdf=lambda *a, **k: "")


def evidence(value, quote):
    return [{"value": value, "section": "正文片段 1", "quote": quote}]


def document_classification(sections):
    quote = sections[0][1]
    paper = "试卷" in quote
    role = "试卷" if paper else "答案"
    fields = {
        "title": evidence(f"数字电子技术 {role}", quote),
        "subjects": evidence("数字电子技术", quote),
        "year": evidence("2023", quote),
        "term": evidence("上学期", quote),
        "exam": evidence("期末", quote),
        "variant": evidence("A卷", quote),
        "types": evidence(role, quote),
        "topics": evidence("时序逻辑", quote),
    }
    return {"fields": fields, "summary": "时序逻辑"}


def test_model_sees_body_and_only_verifiable_fields_survive():
    quote = "数字电子技术 2023 年上学期期末 A卷 时序逻辑"
    response = {"fields": {
        "title": evidence("数字电子技术", quote),
        "year": evidence("2023", quote),
        "exam": {"value": "期末", "section": "正文片段 1", "quote": "期末"},
        "variant": evidence("A卷", "A卷"),
        "edition": evidence("第 10 版", quote),
        "subjects": evidence("线性代数", "虚构的原文"),
    }}
    calls = []

    def chat(messages, **kwargs):
        calls.extend(messages)
        return json.dumps(response)

    result = classify_content(SimpleNamespace(chat=chat), [("正文片段 1", quote)])
    assert set(result["fields"]) == {"title", "year", "exam", "variant"}
    assert quote in calls[1]["content"]


@pytest.mark.asyncio
async def test_content_finds_unhelpfully_named_files_respects_scope_and_deduplicates(test_config):
    root = test_config["public_dir"] / "textbook_and_material"
    course = root / "数电"
    course.mkdir(parents=True)
    paper, duplicate, answer, outside = (course / name for name in ("f0.txt", "f1.txt", "r0.txt", "r1.txt"))
    paper.write_text("数字电子技术 试卷 2023 年 上学期 期末 A卷 时序逻辑", encoding="utf-8")
    duplicate.write_bytes(paper.read_bytes())
    answer.write_text("数字电子技术 答案 2023 年 上学期 期末 A卷 时序逻辑", encoding="utf-8")
    outside.write_text("2023 年上学期期末答案", encoding="utf-8")
    tbd = root / "TBD" / "z.txt"
    tbd.parent.mkdir()
    tbd.write_text(paper.read_text(encoding="utf-8"), encoding="utf-8")
    catalog = MaterialCatalog(root, test_config["find_index_path"].parent / "material_catalog.sqlite3")

    def classify(sections):
        if "数字电子技术" not in sections[0][1]:
            return {"fields": {"subjects": evidence("线性代数", sections[0][1])}, "summary": ""}
        return document_classification(sections)

    assert catalog.update_batch(extract, classify, {})["classified"] == 4
    assert not catalog.records([tbd])
    assert answer in catalog.search(["期末"], course)
    assert paper in catalog.search(["时序逻辑"], course)
    catalog.set_manual("数电/f0.txt", {"topics": ["同步计数器"]})
    assert catalog.records([paper])[paper].fields["topics"][0]["source"] == "manual"
    assert paper in catalog.search(["同步计数器"], course)
    catalog.set_manual("数电/f0.txt", None)
    assert paper not in catalog.search(["同步计数器"], course)
    filesvc = FileService()
    ctx = SimpleNamespace(level=1, group_id=None)
    ai = SimpleNamespace(material_catalog=catalog, semantic_ready=False)
    scope = "public/textbook_and_material/数电"
    result = await material_search.search(
        filesvc, ctx, "数电 2023 上学期 期末 试卷和答案", scope, ai,
    )
    assert result is not None
    assert len(result.hits) == 2
    assert result.hits[0] in (paper, duplicate)
    assert result.hits[1] == answer
    shown = material_search.format_results(result)
    assert shown.splitlines()[1:3] == [
        f"1. 📄 {result.hits[0].name}（标题 数字电子技术 试卷）",
        "2. 📄 r0.txt（标题 数字电子技术 答案）",
    ]
    assert "2023" not in shown and "上学期" not in shown and "A卷" not in shown
    assert result.records[answer].fields["year"][0]["quote"]
    topical = await material_search.search(filesvc, ctx, "时序逻辑", scope, ai)
    assert topical and answer in topical.hits
    assert "时序逻辑见" not in material_search.format_results(topical)
    assert await material_search.search(filesvc, ctx, "期末", scope + "/不存在", ai) is None
    assert await material_search.search(filesvc, ctx, "期末", "admin", ai) is None

    paper.write_text("更换文件内容", encoding="utf-8")
    assert paper not in catalog.search(["时序逻辑"], course)
    assert paper not in catalog.records([paper])
    duplicate.unlink()
    assert catalog.update_batch(extract, classify, {})["layout_changed"] is True
    assert duplicate not in catalog.search(["期末"], course)


def test_result_sizes_only_display_at_large_file_threshold(tmp_path, monkeypatch):
    small = tmp_path / "small.pdf"
    large = tmp_path / "large.pdf"
    threshold = 50 * 1024 * 1024
    sizes = {small: threshold - 1, large: threshold}
    original_stat = Path.stat

    def file_stat(path, *args, **kwargs):
        if path in sizes:
            return SimpleNamespace(st_mode=S_IFREG, st_size=sizes[path])
        return original_stat(path, *args, **kwargs)

    monkeypatch.setattr(Path, "stat", file_stat)
    monkeypatch.setattr(material_search, "LARGE_FILE_WARN_MB", 50)
    query = material_search.parse_query("资料", [])
    result = material_search.SearchResults(query, [small, large], {}, None)
    lines = material_search.format_results(result).splitlines()
    assert lines[1].startswith("1. 📄 small.pdf")
    assert "MB" not in lines[1] and "KB" not in lines[1]
    assert lines[2] == "2. 📄 large.pdf （50.00MB，大文件）"
    assert lines[3:] == [
        "用 /get 序号（如/get 1 2 3 4）获取文件；文件夹会先打包成 zip。",
        "直接回复序号可进入目录并继续按数字下钻。",
        "标记“大文件”的条目发送可能较慢，请耐心等待。",
    ]


def test_retry_reuses_content_without_moving_any_files(tmp_path):
    root = tmp_path / "public"
    course = root / "数学"
    course.mkdir(parents=True)
    path = course / "IMG00001.txt"
    path.write_text("矩阵对角化与特征值", encoding="utf-8")
    catalog = MaterialCatalog(root, tmp_path / "catalog.sqlite3")
    assert catalog.update_batch(extract, None, {})["processed"] == 1
    assert catalog.search(["矩阵对角化"], course) == [path]
    assert catalog.update_batch(extract, None, {})["processed"] == 0
    assert path.is_file()


def test_reads_real_pptx_slide_text(tmp_path):
    path = tmp_path / "presentation.pptx"
    with ZipFile(path, "w") as archive:
        archive.writestr("ppt/slides/slide1.xml",
                         '<a:t xmlns:a="http://schemas.openxmlformats.org/drawingml/2006/main">数字电路触发器</a:t>')
    assert extract(path) == [("幻灯片文件 1", "数字电路触发器")]


def test_legacy_ppt_reads_latest_slide_not_text_from_saved_old_revision():
    def atom(kind, body, flags=0):
        return struct.pack("<HHI", flags, kind, len(body)) + body

    def slide(text):
        text_atom = atom(0x0FA0, text.encode("utf-16-le"))
        return atom(0x03EE, atom(0x040C, atom(0xF00D, text_atom, flags=15), flags=15), flags=15)

    listing = atom(0x0FF0, atom(0x03F3, struct.pack("<I", 2) + bytes(16)), flags=15)
    doc = atom(0x03E8, listing, flags=15)
    data = doc + slide("被替换的课件内容")
    persist = len(data)
    data += atom(0x1772, struct.pack("<III", (2 << 20) | 1, 0, len(doc)))
    first_edit = len(data)
    data += atom(0x0FF5, bytes(8) + struct.pack("<III", 0, persist, 1) + bytes(8))

    updated_slide = len(data)
    data += slide("数字电路触发器")
    persist = len(data)
    data += atom(0x1772, struct.pack("<II", (1 << 20) | 2, updated_slide))
    latest_edit = len(data)
    data += atom(0x0FF5, bytes(8) + struct.pack("<III", first_edit, persist, 1) + bytes(8))
    assert _slide_text(data, latest_edit) == ["数字电路触发器"]
