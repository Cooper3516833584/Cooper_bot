"""Inspect or correct public catalog labels from the bot host."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import sqlite3

from cooper_bot.core.config import AI_MATERIAL_DIR, AI_SEMANTIC_STORE_PATH
from cooper_bot.modules.files.material_catalog import MaterialCatalog


def main() -> None:
    parser = argparse.ArgumentParser(description="查看和修订公共资料库检索标签")
    actions = parser.add_mutually_exclusive_group()
    actions.add_argument("--set", metavar="相对路径", help="用 --fields 指定标签 JSON 文件")
    actions.add_argument("--clear", metavar="相对路径", help="清除该文件的人工标签")
    parser.add_argument("--fields", type=Path, help="JSON 对象，键是分类字段，值是字符串或字符串列表")
    parser.add_argument("--limit", type=int, default=50, help="默认查看待复核条目的最大数量")
    args = parser.parse_args()
    if bool(args.set) != bool(args.fields):
        parser.error("--set 需要与 --fields 一起使用")
    catalog = MaterialCatalog(Path(AI_MATERIAL_DIR), Path(AI_SEMANTIC_STORE_PATH).with_name("material_catalog.sqlite3"))
    if not catalog.database.is_file():
        parser.error("资料目录尚未建立")
    try:
        if args.set:
            fields = json.loads(args.fields.read_text(encoding="utf-8"))
            if not isinstance(fields, dict) or not fields:
                parser.error("标签文件应为非空 JSON 对象")
            catalog.set_manual(args.set, fields)
        elif args.clear:
            catalog.set_manual(args.clear, None)
        else:
            print(json.dumps(catalog.review(limit=max(1, min(args.limit, 1000))), ensure_ascii=False, indent=2))
    except (OSError, ValueError, sqlite3.Error) as error:
        parser.error(str(error))


if __name__ == "__main__":
    main()
