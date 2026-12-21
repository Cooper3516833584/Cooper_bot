from __future__ import annotations

import json

import pytest

from cooper_bot.modules.wechat_mp.content import ImageBlock, ImageRef, SourceArticle, TextBlock
from cooper_bot.modules.wechat_mp.editor import ArticleEditor


def article(*paragraphs, with_image=False):
    blocks = [TextBlock(p) for p in paragraphs]
    if with_image:
        blocks.insert(1, ImageBlock(ImageRef("img1", url="https://img/1")))
    return SourceArticle(1, "原标题", tuple(blocks))


class Gateway:
    def __init__(self, *responses):
        self.responses = list(responses)
        self.calls = []

    def chat(self, messages, **kwargs):
        self.calls.append((messages, kwargs))
        value = self.responses.pop(0) if len(self.responses) > 1 else self.responses[0]
        return value if isinstance(value, str) else json.dumps(value, ensure_ascii=False)


def proposal(**overrides):
    value = {"replacements": [], "digest": "学校举行活动。", "tail": "blue"}
    value.update(overrides)
    return value


def test_minimal_edit_is_applied_and_image_block_stays_in_place():
    gateway = Gateway(proposal(replacements=[{
        "id": 0, "before": "今天下午", "after": "今日下午", "kind": "typo",
    }]))
    edited = ArticleEditor(gateway).edit(article("今天下午，活动在学校举行。", "第二段保持不动。", with_image=True))
    assert edited.blocks[0].text == "今日下午，活动在学校举行。"
    assert isinstance(edited.blocks[1], ImageBlock)
    assert edited.blocks[2].text == "第二段保持不动。"
    assert edited.was_edited
    assert gateway.calls[0][1]["json_mode"] is True
    assert gateway.calls[0][1]["temperature"] == 0.15


def test_number_change_keeps_original_body_and_reports_fallback():
    gateway = Gateway(proposal(replacements=[{"id": 0, "before": "12月14日", "after": "12月15日", "kind": "typo"}]))
    original = article("12月14日，活动举行。")
    edited = ArticleEditor(gateway).edit(original)
    assert edited.blocks == original.blocks and not edited.was_edited
    assert "保留原文" in edited.warnings[0]
    assert len(gateway.calls) == 1


def test_large_rewrite_gets_retried_then_falls_back_to_original():
    rewrite = "这是一段完全重写后的文字，加入了原文没有的许多评价和背景信息以及套话。"
    gateway = Gateway(proposal(replacements=[{"id": 0, "before": "学校今天举行活动。", "after": rewrite, "kind": "sentence"}]))
    edited = ArticleEditor(gateway).edit(article("学校今天举行活动。"))
    assert edited.blocks[0].text == "学校今天举行活动。"
    assert not edited.was_edited
    assert len(gateway.calls) == 2
    assert any("保留原文" in warning for warning in edited.warnings)
    assert edited.tail_theme == "green"


def test_ambiguous_or_unmatched_replacement_is_rejected_and_retried():
    gateway = Gateway(proposal(replacements=[{"id": 0, "before": "不存在的段落", "after": "x", "kind": "typo"}]))
    edited = ArticleEditor(gateway).edit(article("原文。"))
    assert edited.blocks[0].text == "原文。"
    assert len(gateway.calls) == 2


def test_bad_digest_and_tail_fall_back_safely():
    gateway = Gateway(proposal(digest="字" * 121, tail="../../etc/passwd"))
    edited = ArticleEditor(gateway).edit(article("活动于今日举行。", "第二段。"))
    assert edited.digest == "活动于今日举行。"
    assert edited.tail_theme == "green"
    assert len(edited.warnings) == 2


def test_added_ai_cliche_is_rejected_and_original_kept():
    gateway = Gateway(proposal(replacements=[{
        "id": 0, "before": "学校今天举行活动。", "after": "据悉，学校今天举行活动。", "kind": "sentence",
    }]))
    edited = ArticleEditor(gateway).edit(article("学校今天举行活动。"))
    assert edited.blocks[0].text == "学校今天举行活动。"
    assert not edited.was_edited
    assert len(gateway.calls) == 2


def test_invalid_json_and_gateway_failure_keep_original_for_drafting():
    edited = ArticleEditor(Gateway("not-json")).edit(article("原文第一句。"))
    assert edited.blocks[0].text == "原文第一句。"
    assert edited.digest == "原文第一句。"

    class Broken:
        def chat(self, *args, **kwargs):
            raise RuntimeError("secret config should not leak")

    failed = ArticleEditor(Broken()).edit(article("原文。"))
    assert failed.blocks[0].text == "原文。"
    assert "secret" not in failed.warnings[0]


def test_no_edits_is_allowed_and_model_digest_is_kept():
    edited = ArticleEditor(Gateway(proposal(digest="校园活动于今日举行。"))).edit(article("校园活动于今日举行。"))
    assert not edited.was_edited
    assert edited.digest == "校园活动于今日举行。"
    assert edited.tail_theme == "blue"


@pytest.mark.parametrize("inline", [False, True])
def test_model_byline_moves_exact_original_to_structured_fields(inline):
    original = "（喻家山下编辑甲、乙综合学校官网）"
    body = "活动在校内（主校区）举行。"
    proposal_with_credit = proposal(byline={"original": original, "editors": ["甲", "乙"], "source": "学校官网"})
    source_article = article(body + original, with_image=True) if inline else article(body, original, with_image=True)
    edited = ArticleEditor(Gateway(proposal_with_credit)).edit(source_article)
    assert edited.blocks[0] == TextBlock(body) and isinstance(edited.blocks[1], ImageBlock)
    assert len(edited.blocks) == 2
    assert edited.editors == ("甲", "乙") and edited.source == "学校官网"


@pytest.mark.parametrize("byline", [
    None,
    {"original": "（喻家山下编辑甲）", "editors": ["乙"], "source": ""},
    {"original": "（喻家山下编辑甲）", "editors": ["甲"], "source": "学校官网"},
    {"original": "喻家山下编辑甲", "editors": ["甲"], "source": ""},
])
def test_missing_or_unverifiable_model_byline_leaves_original_blocks(byline):
    original = article("活动举行。", "（喻家山下编辑甲）")
    edited = ArticleEditor(Gateway(proposal(byline=byline))).edit(original)
    assert edited.blocks == original.blocks
    assert edited.editors == () and edited.source == ""
