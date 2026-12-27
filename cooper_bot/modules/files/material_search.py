"""Rank ordinary paths, extracted document text, and semantic candidates together."""
from __future__ import annotations

import asyncio
from collections import Counter
from dataclasses import dataclass, replace
from pathlib import Path
import re
import sqlite3
import unicodedata

from cooper_bot.core.config import LARGE_FILE_WARN_MB
from cooper_bot.modules.files.filesvc import FileService, _FIND_ALIAS_MAP
from cooper_bot.modules.files.material_catalog import MaterialCatalog, MaterialRecord
from cooper_bot.modules.files.material_text import compact


_YEAR = re.compile(r"(?<!\d)20\d{2}(?!\d)")
_EXAM = re.compile(r"期中|期末")
_SEMESTER = re.compile(r"上学期|下学期|秋季学期|春季学期|第?[一二12]学期")
_KIND_WORDS = {
    "试卷": ("历年卷", "期末卷", "期中卷", "真题", "试卷", "考试卷", "试题", "卷子"),
    "答案": ("参考答案", "答题解析", "答案", "题解"),
    "题库": ("题库", "习题集", "例题", "练习题"),
    "教材": ("教材", "课本"),
    "课件": ("幻灯片", "课件", "ppt"),
    "讲义": ("讲义",),
    "作业": ("作业",),
    "实验": ("实验报告", "实验"),
    "复习提纲": ("复习提纲", "复习重点", "复习笔记"),
}
_CHAT_WORDS = re.compile(r"有没有|帮我找(?:一下)?|麻烦找(?:一下)?|想找|想要|给我|求一份|资料|怎么样")
_SPLIT = re.compile(r"[\s，、。！？?!；;／/]+")


@dataclass(frozen=True)
class Query:
    raw: str
    exact: str
    course: str
    aliases: tuple[str, ...]
    years: tuple[str, ...]
    exam: str
    semester: str
    kinds: tuple[str, ...]
    topical: tuple[str, ...]
    terms: tuple[str, ...]
    browse: bool
    natural: bool


@dataclass
class SearchResults:
    query: Query
    hits: list[Path]
    records: dict[Path, MaterialRecord]
    catalog: MaterialCatalog | None
    relaxed: tuple[str, ...] = ()


def _semester(text: str) -> str:
    match = _SEMESTER.search(text)
    if match is None:
        return ""
    return "上学期" if any(word in match[0] for word in ("上", "秋", "一", "1")) else "下学期"


def parse_query(raw: str, courses: list[str]) -> Query:
    raw = unicodedata.normalize("NFKC", raw[:512]).strip()
    key = compact(raw)
    course_keys = {compact(name) for name in courses}
    vocabulary = course_keys | set(_FIND_ALIAS_MAP)
    vocabulary.add("高数")
    course = next((
        name for name in sorted(vocabulary, key=lambda item: (-len(item), item))
        if len(name) >= 2 and (name == key or (name != "信号" and name in key))
    ), "")
    alias_set = set(_FIND_ALIAS_MAP.get(course, ()))
    if course == "高数":
        alias_set.update(("高等数学", "微积分"))
    aliases = (course, *sorted(alias_set - {course}, key=lambda item: (-len(item), item))) if course else ()
    specificity = key.replace(course, "", 1) if course else key
    years = tuple(dict.fromkeys(_YEAR.findall(raw)))
    stage = _EXAM.search(specificity)
    exam = stage[0] if stage else ""
    semester = _semester(specificity)
    marker_text = specificity.casefold()
    kinds = tuple(kind for kind, words in _KIND_WORDS.items() if any(word in marker_text for word in words))
    # A named course such as 大学物理实验 keeps its full name and can still be browsed.
    browse = bool(course and key == course)
    exact = key if re.search(r"\.[a-zA-Z0-9]{1,7}$", raw) else ""
    if exact:
        # A literal filename remains usable even if it contains facet-like words.
        kinds = ()
        exam = ""
        semester = ""
        years = ()
        browse = False
    rest = _CHAT_WORDS.sub(" ", raw)
    if course:
        rest = rest.replace(course, " ", 1)
    rest = _YEAR.sub(" ", _SEMESTER.sub(" ", _EXAM.sub(" ", rest)))
    for kind in kinds:
        for word in _KIND_WORDS[kind]:
            rest = re.sub(re.escape(word), " ", rest, flags=re.IGNORECASE)
    topical = tuple(
        word for token in _SPLIT.split(rest)
        if len(word := compact(token.strip("的和与及要找求"))) >= 2 and word != course
    )
    if exact or browse:
        topical = ()
    main = (course, *years, exam, semester, *kinds, *topical)
    terms = tuple(dict.fromkeys(word for word in (*main, *aliases) if word)) or (key,)
    natural = bool(_CHAT_WORDS.search(raw) or (course and topical) or len(key) >= 15)
    return Query(raw, exact, course, aliases, years, exam, semester, kinds, topical, terms, browse, natural)


def _resolved_paths(paths, bases: list[Path]) -> list[Path]:
    found = []
    for path in paths:
        try:
            path = path.resolve()
        except (OSError, RuntimeError):
            continue
        if any(path.is_relative_to(base) for base in bases) and path.exists():
            found.append(path)
    return list(dict.fromkeys(found))


def _matches_course(names: tuple[str, ...], aliases: tuple[str, ...]) -> bool:
    return any(name == alias or (len(alias) >= 3 and name.startswith(alias))
               for name in names for alias in aliases)


def _rank(
    query: Query, root: Path, primary: list[Path], body: list[Path], semantic: list[Path],
    records: dict[Path, MaterialRecord], course_dirs: list[Path],
) -> list[Path]:
    scores: dict[Path, float] = {}
    for paths, weight in ((primary, 32), (body, 25), (semantic, 18), (course_dirs, 22)):
        for index, path in enumerate(paths):
            scores[path] = scores.get(path, 0.0) + weight / (1 + index / 8)
    ranked = []
    query_compact = compact(query.raw)
    for path, score in scores.items():
        record = records.get(path)
        values = record.values if record is not None else lambda _key: ()
        title = values("title")
        file_name = compact(path.name)
        literal = file_name == query_compact or compact(path.stem) == query_compact or query_compact in map(compact, title)
        if query.exact and not literal:
            # Still provide fuzzy filename matches when the exact spelling is unavailable.
            score -= 25
        if literal:
            score += 220
        is_dir = path.is_dir()
        relative = path.relative_to(root) if path.is_relative_to(root) else None
        parts = relative.parts if relative else (path.parent.name, path.name)
        course_hint = parts[0] if relative else path.parent.name
        owned_courses = tuple(map(compact, values("subjects"))) or (compact(course_hint),)
        if query.course:
            if query.course in owned_courses:
                score += 105
            elif _matches_course(owned_courses, query.aliases):
                score += 74
            elif not query.browse and (not literal) and (query.years or query.exam or query.semester or query.kinds or relative):
                continue
        if query.browse and relative and len(parts) == 1 and is_dir and _matches_course(owned_courses, query.aliases):
            score += 120
        if not query.browse and not literal:
            if is_dir and (query.years or query.kinds or query.exam or query.semester):
                continue
            # When a document itself has an evidenced field, it wins over the directory.
            name_hint = " ".join(parts[-3:]).casefold()
            year_hint = " ".join(values("year")) or name_hint
            if query.years and not set(query.years).issubset(_YEAR.findall(year_hint)):
                continue
            stage_hint = " ".join(values("exam")) or name_hint
            if query.exam and query.exam not in stage_hint:
                continue
            if query.semester and _semester(" ".join(values("term")) or name_hint) != query.semester:
                continue
            kinds = values("types")
            if not kinds:
                kinds = tuple(kind for kind, words in _KIND_WORDS.items() if any(word in name_hint for word in words))
            if query.kinds and not set(query.kinds).intersection(kinds):
                continue
            if query.years:
                score += 34
            if query.exam:
                score += 27
            if query.kinds:
                score += 26 if values("types") else 16
            explicit = compact(" ".join((*title, *values("topics"), path.stem)))
            score += 13 * sum(term in explicit for term in query.topical)
        ranked.append((score, len(parts), path.name.casefold(), str(path).casefold(), path))

    ranked.sort(key=lambda item: (-item[0], *item[1:4]))
    output = []
    digests = set()
    for *_, path in ranked:
        record = records.get(path)
        digest = record.digest if record is not None else ""
        if digest and digest in digests:
            continue
        if digest:
            digests.add(digest)
        output.append(path)
    if {"试卷", "答案"}.issubset(query.kinds):
        output = _group_exam_pairs(output, records)
    return output


def _group_exam_pairs(paths: list[Path], records: dict[Path, MaterialRecord]) -> list[Path]:
    groups: dict[tuple, list[Path]] = {}
    for path in paths:
        record = records.get(path)
        if record is None:
            continue
        key = tuple(tuple(map(compact, record.values(field))) for field in ("subjects", "year", "exam", "variant"))
        if all(key):
            groups.setdefault(key + (record.values("edition"),), []).append(path)
    partners = {}
    for members in groups.values():
        if len(members) != 2:
            continue
        first, second = members
        kinds = {tuple(records[path].values("types")): path for path in members}
        paper = kinds.get(("试卷",))
        answer = kinds.get(("答案",))
        if paper is not None and answer is not None:
            partners[first] = (paper, answer)
            partners[second] = (paper, answer)
    ordered = {}
    for path in paths:
        ordered.update((item, None) for item in partners.get(path, (path,)))
    return list(ordered)


def _load_local(filesvc: FileService, ctx, keyword, in_dir, catalog):
    bases = filesvc.find_bases(ctx, in_dir)
    if not bases:
        return None
    public = next((item.path for item in filesvc.roots if item.name == "public"), None)
    root = (public / "textbook_and_material").resolve() if public is not None else None
    if isinstance(catalog, MaterialCatalog):
        root = catalog.root
    material_base = None
    if root is not None:
        for base in bases:
            if root.is_relative_to(base):
                material_base = root
                break
            if base.is_relative_to(root):
                material_base = base
                break
    course_dirs = []
    if material_base is not None and root.is_dir():
        course_dirs = sorted(
            (path for path in root.iterdir() if path.is_dir() and path.name.casefold() != "tbd"),
            key=lambda path: path.name.casefold(),
        )
    query = parse_query(keyword, [path.name for path in course_dirs])
    text = query.raw if query.exact or not any((query.course, query.years, query.kinds, query.exam, query.semester)) else " ".join(
        term for term in (query.course, *query.years, query.exam, query.semester, *query.kinds, *query.topical) if term
    )
    primary = _resolved_paths(filesvc.find(ctx, text, in_dir=in_dir), bases)
    preferred_dirs = _resolved_paths(
        [path for path in course_dirs if query.browse and _matches_course((compact(path.name),), query.aliases)],
        bases,
    )
    body = []
    if isinstance(catalog, MaterialCatalog) and material_base is not None:
        try:
            body = _resolved_paths(catalog.search(list(query.terms), material_base), bases)
        except (sqlite3.Error, OSError, ValueError) as error:
            filesvc._log_warning(f"资料正文检索暂不可用：{type(error).__name__}")
    return query, bases, root or bases[0], material_base, primary, body, preferred_dirs


def _rank_with_records(query, root, primary, body, semantic, course_dirs, catalog):
    records = {}
    if isinstance(catalog, MaterialCatalog):
        try:
            records = catalog.records(list(dict.fromkeys([*primary, *body, *semantic])))
        except (sqlite3.Error, OSError, ValueError):
            pass
    hits = _rank(query, root, primary, body, semantic, records, course_dirs)
    relaxed = ()
    if not hits and query.course:
        facets = [(name, label, value) for name, label, value in (
            ("exam", query.exam, ""), ("years", "年份" if query.years else "", ()),
            ("semester", query.semester, ""), ("kinds", "资料类型" if query.kinds else "", ()),
        ) if label]
        for group in [[facet] for facet in facets] + ([facets] if len(facets) > 1 else []):
            adjusted = replace(query, **{name: value for name, _, value in group})
            hits = _rank(adjusted, root, primary, body, semantic, records, course_dirs)
            if hits:
                relaxed = tuple(label for _, label, _ in group)
                break
    return SearchResults(query, hits, records, catalog if isinstance(catalog, MaterialCatalog) else None, relaxed)


async def search(filesvc: FileService, ctx, keyword, in_dir, aisvc, *, semantic_mode=False) -> SearchResults | None:
    catalog = getattr(aisvc, "material_catalog", None)
    candidates = await asyncio.to_thread(_load_local, filesvc, ctx, keyword, in_dir, catalog)
    if candidates is None:
        return None
    query, bases, root, material_base, primary, body, course_dirs = candidates
    local = await asyncio.to_thread(_rank_with_records, query, root, primary, body, [], course_dirs, catalog)
    if (material_base is None or not getattr(aisvc, "semantic_ready", False) or query.browse
            or query.exact and local.hits or not (semantic_mode or query.natural or local.relaxed or len(local.hits) < 3)):
        return local
    try:
        semantic = await asyncio.wait_for(
            aisvc.semantic_find_paths(query.raw, limit=32, base=material_base, timeout=4.0), timeout=5.0,
        )
    except Exception as error:
        filesvc._log_warning(f"资料语义检索暂不可用：{type(error).__name__}")
        return local
    if not semantic:
        return local
    scoped = await asyncio.to_thread(_resolved_paths, semantic, bases)
    return await asyncio.to_thread(_rank_with_records, query, root, primary, body, scoped, course_dirs, catalog)


def _display(text: str, max_chars: int) -> str:
    text = " ".join(text.split()).replace("[CQ:", "［CQ:")
    return text if len(text) <= max_chars else text[:max_chars - 1] + "…"


def format_results(result: SearchResults) -> str:
    paths = result.hits
    names = Counter(path.name.casefold() for path in paths)
    lines = [f"搜索结果：共 {len(paths)} 条"]
    has_large = False
    if result.relaxed:
        withheld = "、".join(result.relaxed)
        lines.append(f"没有完全匹配的资料。以下为同课程结果，未限定{withheld}。")
    for number, path in enumerate(paths, 1):
        if path.is_dir():
            lines.append(f"{number}. 📁 {_display(path.name, 65)}/")
            continue
        entry = result.records.get(path)
        name = _display(path.name, 66)
        title = entry.values("title") if entry is not None else ()
        if title and compact(title[0]) != compact(path.stem):
            name = f"{_display(title[0], 55)}（原文件 {_display(path.name, 44)}）"
        location = ""
        if names[path.name.casefold()] > 1:
            parent = path.parent.relative_to(result.catalog.root).as_posix() if (
                result.catalog is not None and path.is_relative_to(result.catalog.root)
            ) else f"{path.parent.parent.name}/{path.parent.name}"
            location = f"  {_display(parent, 60)}"
        large = ""
        try:
            size = path.stat().st_size / (1024 * 1024)
            if size >= LARGE_FILE_WARN_MB:
                large = f" （{size:.2f}MB，大文件）"
                has_large = True
        except OSError:
            pass
        lines.append(f"{number}. 📄 {name}{large}{location}")
    lines.append("用 /get 序号（如/get 1 2 3 4）获取文件；文件夹会先打包成 zip。")
    lines.append("直接回复序号可进入目录并继续按数字下钻。")
    if has_large:
        lines.append("标记“大文件”的条目发送可能较慢，请耐心等待。")
    return "\n".join(lines)
