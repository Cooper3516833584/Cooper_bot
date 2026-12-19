from __future__ import annotations

import pytest

from cooper_bot.modules.wechat_mp.api import WeChatDraftAPI, WeChatError, WeChatOutcomeUnknown


class StubAPI(WeChatDraftAPI):
    def __init__(self):
        super().__init__("wx-test", "not-a-real-secret")
        self.requests = []
        self.fail_next_upload_once = False
        self.unknown_draft = False
        self.n = 0

    async def _request_once(self, method, path, *, params=None, json_body=None, form=None, stage="wechat", mutation=False):
        self.requests.append({"method": method, "path": path, "params": dict(params or {}),
                              "json": json_body, "has_form": form is not None})
        if path == "/cgi-bin/stable_token":
            self.n += 1
            return {"access_token": f"token-{self.n}", "expires_in": 7200}
        if path == "/cgi-bin/media/uploadimg":
            if self.fail_next_upload_once:
                self.fail_next_upload_once = False
                raise WeChatError(stage, 40001)
            return {"url": "https://mmbiz.qpic.cn/content", "errcode": 0}
        if path == "/cgi-bin/material/add_material":
            return {"media_id": "cover-media", "url": "https://mmbiz.qpic.cn/cover"}
        if path == "/cgi-bin/draft/add":
            if self.unknown_draft:
                raise WeChatOutcomeUnknown(stage, "network_result_unknown")
            return {"media_id": "draft-media"}
        raise AssertionError(path)


@pytest.mark.asyncio
async def test_token_is_cached_and_upload_returns_url():
    api = StubAPI()
    first = await api.access_token()
    second = await api.access_token()
    assert first == second == "token-1"
    assert sum(1 for item in api.requests if item["path"] == "/cgi-bin/stable_token") == 1
    url = await api.upload_image(b"data", "a.jpg", "image/jpeg")
    assert url == "https://mmbiz.qpic.cn/content"
    req = api.requests[-1]
    assert req["method"] == "POST" and req["params"]["access_token"] == "token-1" and req["has_form"]


@pytest.mark.asyncio
async def test_invalid_token_is_reacquired_once_for_non_draft_mutation():
    api = StubAPI()
    api.fail_next_upload_once = True
    assert await api.upload_image(b"data", "a.jpg", "image/jpeg") == "https://mmbiz.qpic.cn/content"
    tokens = [item["params"]["access_token"] for item in api.requests if item["path"] == "/cgi-bin/media/uploadimg"]
    assert tokens == ["token-1", "token-2"]


@pytest.mark.asyncio
async def test_cover_and_draft_request_fields_and_only_draft_endpoint_is_used():
    api = StubAPI()
    assert await api.upload_permanent_image(b"cover", "cover.jpg", "image/jpeg") == "cover-media"
    article = {"title": "快讯 | 标题", "author": "喻家山下", "digest": "摘要。",
               "content": "<p>正文</p>", "thumb_media_id": "cover-media"}
    assert await api.add_draft(article) == "draft-media"
    cover = next(item for item in api.requests if item["path"] == "/cgi-bin/material/add_material")
    assert cover["params"]["type"] == "image"
    draft = next(item for item in api.requests if item["path"] == "/cgi-bin/draft/add")
    assert draft["json"] == {"articles": [article]}
    assert all("freepublish" not in item["path"] and "mass/send" not in item["path"] for item in api.requests)


@pytest.mark.asyncio
async def test_draft_outcome_unknown_is_exposed_for_no_retry_handling():
    api = StubAPI()
    api.unknown_draft = True
    with pytest.raises(WeChatOutcomeUnknown):
        await api.add_draft({"title": "x"})


@pytest.mark.asyncio
async def test_credentials_are_not_in_errors():
    class Bad(StubAPI):
        async def _request_once(self, *args, **kwargs):
            raise WeChatError(kwargs.get("stage", "wechat"), 40125)

    api = Bad()
    with pytest.raises(WeChatError) as caught:
        await api.access_token()
    assert "not-a-real-secret" not in str(caught.value) and "not-a-real-secret" not in repr(caught.value)
