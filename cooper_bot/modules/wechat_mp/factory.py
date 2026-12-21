"""Build the WeChat draft service from private local configuration."""
from __future__ import annotations

import json

from cooper_bot.core import config
from .api import WeChatDraftAPI
from .service import WeChatDraftService


def _load_credentials(path) -> tuple[str, str] | None:
    try:
        raw = json.loads(path.read_text(encoding="utf-8-sig"))
    except (OSError, ValueError):
        return None
    if not isinstance(raw, dict):
        return None
    app_id, app_secret = raw.get("app_id"), raw.get("app_secret")
    if not isinstance(app_id, str) or not app_id.strip() or not isinstance(app_secret, str) or not app_secret.strip():
        return None
    return app_id.strip(), app_secret.strip()


def create_wechat_draft_service(log, gateway, *, allowed_group_ids):
    if not config.WECHAT_DRAFT_ENABLED:
        return None
    credentials = _load_credentials(config.WECHAT_DRAFT_CREDENTIALS_PATH)
    if credentials is None:
        log.warning("公众号快讯功能已启用，但私有凭据缺失或格式不正确")
        return None
    try:
        api = WeChatDraftAPI(*credentials)
        service = WeChatDraftService(
            log, gateway=gateway, api=api,
            asset_dir=config.WECHAT_DRAFT_ASSET_DIR,
            state_path=config.WECHAT_DRAFT_STATE_PATH,
            allowed_group_ids=allowed_group_ids,
        )
    except (OSError, ValueError) as exc:
        log.warning(f"公众号快讯服务初始化失败 ({type(exc).__name__})")
        return None
    if not config.WECHAT_DRAFT_ASSET_DIR.is_dir():
        log.warning("公众号快讯素材目录不存在，发送 /wechat 时会提示缺少素材")
    else:
        log.info("公众号快讯草稿功能已启用")
    return service
