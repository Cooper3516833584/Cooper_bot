# 配置入口

实际运行配置统一位于 `config/private/`，整个目录不提交到 Git。
公开仓库只保存 `config/examples/` 下的示例。示例不会自动作为运行配置加载。

首次部署时，将所需的示例复制到 `config/private/` 的相同相对位置，去掉文件名末尾的 `.example`，再填写实际值。
例如 `examples/ai/prompts/chat/group_overrides.json.example` 对应 `private/ai/prompts/chat/group_overrides.json`。
Kimi 默认使用 `public_home_security.example.toml` 和 `public.md.example`（仅 WebSearch）。飞书只读模式使用文件名含 `_feishu` 的独立样例；只有设置 `AI_FEISHU_ENABLED=true` 并完成 MCP/凭证配置后才切换，部署与回滚见飞书说明。

轮换百炼 API Key 时只需修改 `config/private/api_key.txt` 第 2 行并重启 bot。启动时会把密钥同步到使用同一百炼端点的公共和管理员 profile。第 5、6 行的 DeepSeek Search API 配置独立维护。

管理员 Kimi 将 `examples/ai/kimi/admin_background.example.toml` 的后台策略合并到 `AI_KIMI_ADMIN_HOME/config.toml`，不要覆盖认证或模型配置。bot 会为管理员子进程固定主轮结束即退出并清理辅助任务；本机配置同时关闭 Bash 超时自动转后台，长任务需显式设置合理 timeout。现有管理员总时限仍为 480 秒，公共 profile 的工具权限策略不变。

| 文件或目录 | 用途 | 修改后生效方式 |
| --- | --- | --- |
| `settings.env` | 模型、记忆、视觉、文件收发、保留策略、日历测试目标及诊断设置 | 重启 |
| `secrets.env` | NapCat 账号、token、管理员、邮箱账号及凭据 | 重启；NapCat 账号设置另需按原方式重建容器 |
| `permissions.json` | `group_levels` 群权限下限映射，级别为整数 0 到 3 | 重启 |
| `api_key.txt` | 第 1、2 行为文本模型端点和密钥，第 3、4 行为向量服务端点和密钥。`AI_SEARCH_USE_SEPARATE_PROVIDER=true` 时，第 5、6 行为 DeepSeek Search API 的端点和密钥。空行必须保留 | 按模型服务原有加载方式 |
| `ai/prompts/chat/persona.txt` | 默认系统角色提示词 | 重启 |
| `ai/prompts/chat/group_overrides.json` | 群聊角色覆盖 | 自动重读 |
| `ai/prompts/chat/private_overrides.json` | 私聊角色覆盖 | 自动重读 |
| `ai/prompts/notice/prompts.json` | 群通知分类和省流提示词覆盖 | 自动重读 |
| `ai/prompts/kimi/` | 公共和管理员 agent 提示词 | 修改后重启 |
| `ai/prompts/` 其余文件 | 邮件、资料、日历、记忆、视觉、审核、联网等业务提示词 | 修改后重启 |
| `ai/kimi/` | Kimi 环境与安全配置参考，非提示词 | 按部署说明 |
| `wechat/credentials.json` | 公众号图文草稿的 AppID、AppSecret，仅启用该功能时读取 | 重启 |
| `feishu/credentials.json` | 飞书自建应用凭证，仅在 `AI_FEISHU_ENABLED=true` 时传给 public Kimi 子进程 | 重启 |
| `calendar/daily_calendar_config.json` | 按群设置的每日提醒 | 自动重读 |
| `calendar/topic_reminder_config.json` | 飞书选题提醒，每日北京时间22:50；默认仅私聊 `ADMIN_USERS` | 自动重读 |
| `calendar/editor_duty_config.json` | 值班群、发布账号、排除名单、日期与策略 | `group_id`、`publisher_id`、`submission_delivery` 修改后重启；其余设置自动重读 |
| `calendar/wechat_duty_roster.json`、`calendar/xiaohongshu_duty_roster.json` | 早八编辑提醒使用的微信和小红书周轮值名单 | 早八提醒时读取 |
| `replies/` | 精确、关键词、连续文本回复 | 自动重读 |
| `wiki/1037wiki_categories.json` | Wiki 分类资源 | 按工具原有加载方式 |
| `url_and_token.txt`、`1037wiki_refresh_token.txt` | Wiki 认证，保留自动刷新写回格式 | 按工具原有加载方式 |

主媒体群由 calendar/editor_duty_config.json 的 group_id 指定。迁移时同步修改选题提醒和每日历的目标群。可在 settings.env 中配置 EDITORIAL_WORKFLOW_EXTRA_GROUP_IDS，为其他群启用相同流程。各群独立读写 QQ 群历史与任务状态。群聊和文件、链接摘要的提示词覆盖、日历和复读规则需在各自配置中增加目标群条目。

环境变量优先级：**已有系统环境变量 > `secrets.env` > `settings.env` > 代码中的通用默认值**。
保留 `secrets.env` 中旧功能键的兼容性，但维护新设置时请放进 `settings.env`，避免重复定义。
文件中的空值按原有解析规则回退到默认值。示例中的空群列表、零值目标不会启用定向提醒。

AI 提示词的完整目录、变量和生效范围见 [PROMPTS.md](PROMPTS.md)。提示词文件不使用环境变量的空值回退规则。

`CALENDAR_TEST_GROUP_ID` 指定 `/calendartest` 使用的群级配置；未设置时使用通用日历参数，不发送到目标群。
`MEMORY_PROBE_SCOPE` 和 `MEMORY_PROBE_ACTOR` 仅供手动诊断脚本使用，也可用命令行参数覆盖。
`LAUNCHER_PYTHON_PATH` 和 `LAUNCHER_PY_PATH` 可指定 Windows 启动器使用的解释器。

媒体群的投稿线索提醒沿用编辑排班。`submission_delivery` 设为 `editors` 时私聊当值编辑，设为 `admin` 时仅私聊 `ADMIN_USERS`，省略时采用 `admin`。设为 `off` 可关闭提醒。私聊正文包含标题、事实摘要和可用的原链接。

在 `editor_duty_config.json` 启用 `daily_editor_announcement` 后，bot 每天北京时间 08:00 在主媒体群 @ QQ、小红书和微信编辑。QQ 沿用当天排班和临时换班。微信和小红书名单均从 `anchor_monday` 所在周的 `anchor_editor` 开始，之后每周一按 `rotation` 顺序轮换。实际姓名和 QQ 号填入私有配置。

飞书只读 MCP 默认关闭。凭证只能放在 `config/private/feishu/credentials.json`，不得放入 `secrets.env`；详见 [飞书只读 MCP 部署与回滚](../docs/feishu_readonly_mcp.md)。

选题提醒独立使用上述凭证，通过飞书只读记录查询 API 获取结构化数据，不依赖 Kimi 或其飞书开关。成员按“负责人或参与人＋立项日期”统计立项。完成状态为“已送审待发布”或“已发布”，且结项日期在本月、不晚于播报时刻的选题计为完成（每月15日起展示）。部长按系统创建人、创建时间统计前天零点至播报时刻的新增数。缺失日期的相关记录会提示未计入。测试期保持 `admin_only: true`；确认后才设为 `false` 并填写目标 `group_id`。未启用或管理员为空时不会转发到群。断线重连后仅补发当天22:50后的报告，发送结果不明时保留状态避免自动重发；状态位于 `runtime/state/topic_reminder/state.json`，不会上传 Git。真实表标识及名单仅填写在私有配置中。

公众号图文草稿默认关闭。个人权限 2 级及以上的用户可在审稿群或私聊中引用文字、图文稿件或合并转发，发送 `/wechat` 生成草稿，`#快讯#` 沿用原版式。私有凭据、素材、部署和回滚见 [公众号图文草稿](../docs/wechat_draft.md)；不要把真实 AppSecret 写入示例、环境变量或仓库。

群发选题提醒可在私有配置中填写 `member_qq`，键为 `members` 中的姓名，值为 QQ 号（正整数）。每月 1–15 日只显示姓名，16 日起两行进度名单中的姓名可直接替换为 @，同一成员出现在两行时分别 @。未配置 QQ 号的成员仍显示姓名。

如需在 22:50 群播报中提醒新增的“已送审待发布”选题，可在私有配置的 `review_reminder_qq` 中填写 `scheduler`（排期人）和 `table_editor`（更新表状态的人）的 QQ 号，均为正整数。首份快照只记基线，后续按记录 ID 对比。新增选题或原选题变为该状态时，播报会列出选题并分别 @ 两人。

启动器默认查找当前用户桌面下的 `Cooper_bot`，其他位置可设置系统环境变量 `COOPER_BOT_ROOT`。

聊天记录、权限数据库、提交记录、日历发送状态、Kimi profile 认证与缓存仍按原有格式保存在运行目录，
它们不是可编辑功能配置。`runtime/`、`storage/` 均不提交到 Git；Kimi profile home 如配置在仓库外，也须自行妥善保管。
回复图片仍放在 `storage/auto_replies/images/`，不扩大 NapCat 的文件挂载和访问范围。

提交前检查 `git diff --cached` 和 `git ls-files config/private runtime storage`，确保真实配置和运行数据没有进入暂存区。
仅添加 `.gitignore` 不会取消已跟踪文件；现有部署迁移时应先保留本地配置，再取消旧配置的 Git 跟踪。
