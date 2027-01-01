# v2/ 完整重构变更摘要

原代码完全不动，所有重构在本目录执行。

---

## Phase 1: 清理死代码

| 文件 | 变更 |
|------|------|
| `pipeline/audio.py` | 删除 `download_file_with_wget`、`download_file_with_requests`；移除未使用的 `tempfile`、`urlparse`、`urlunparse` 导入 |
| `pipeline/seo.py` | 移除未使用的 `from .audio import download_file` |
| `pipeline/config.py` | **修复 latent bug**：实现缺失的 `normalize_runtime_source` 函数 |
| `pipeline/config.py` | 修复 `collect_runtime_config_snapshot` 默认值不匹配 + 缩进修复 |
| `backend/api/tests.py` | 移除未使用的 `from pydantic import BaseModel as _BM` |
| `backend/models/` | 移除未使用的 `ChannelConfigUpdate` 类、`Any`/`Field` 导入 |
| `hf_workers/vps_relay/app.py` | **修复 bug**：`_reset_stuck_jobs` 添加 `return count` |
| `hf_workers/vps_relay/app.py` | **修复 bug**：`_YT_DAILY_PUBLISH_LIMIT` 硬编码改用 panel 配置值 |

## Phase 2: 消除重复代码

| 重复项 | 消除方式 | 份数 |
|--------|----------|------|
| `_extract_youtube_video_id` | 提取到 `runtime.py` 的 `extract_youtube_video_id` | 2→1 |
| 日志捕获类 | 新建 `pipeline/log_capture.py` | 3→1 |
| 测试请求模型 (5个) | 新建 `backend/api/test_models.py` | 2→1 |
| `_get_vps_relay_url` | 新建 `backend/api/shared.py` | 2→1 |
| `download_file_from_url` | 改用 `audio.download_file` | 2→1 |
| OAuth UPSERT SQL | 提取为 `_upsert_youtube_credentials` | 3→1 |
| TG 缓存 `shutil.copy2` 循环 | 新建 `pipeline/stages.py` 的 `preset_tg_cached_denoised` | 2→1 |
| POSTGRES_DSN 注入 | 提取到 `config_service.resolve_postgres_dsn()` | 3→1 |
| `_update_worker_stats` SQL | 提取到 `hf_workers/shared.py` 的 `upsert_worker_stats` | 2→1 |
| PROJECT_FLAG status 解析 | 统一使用 `normalize_text_items`（pipeline/runtime.py + hf_workers/shared.py） | 3→1 |

## Phase 3: 中等架构改进

| 改进项 | 文件 | 变更 |
|--------|------|------|
| 无限重试加保护 | `pipeline/cover.py` | `while True` → `while attempt < 10` |
| 无限重试加保护 | `pipeline/seo.py` | `while True` → `while attempt < 10` |
| Pydantic v1→v2 | `backend/models/*.py` | `class Config` → `model_config = ConfigDict(...)` |
| Pydantic v1→v2 | `backend/models/book.py` | `tags: list[str] = []` → `Field(default_factory=list)` |
| Pydantic v1→v2 | `backend/settings.py` | `class Config` → `model_config = SettingsConfigDict(...)` |
| async→sync | `backend/api/*.py` (6个文件, 41个路由) | `async def` → `def` |
| **拆分 tests.py** | `backend/api/` | 1137行 → 5个文件: `tests.py`(聚合) + `_test_shared.py`(106行) + `tests_ai.py`(231行) + `tests_upload.py`(146行) + `tests_tg_download.py`(197行) + `tests_bgm.py`(478行) |

## 新增文件

| 文件 | 用途 |
|------|------|
| `pipeline/log_capture.py` | 共享日志捕获（LogCapture, CapturingHandler, capture_logs, logs_text） |
| `pipeline/stages.py` | Pipeline 共享处理阶段（preset_tg_cached_denoised） |
| `backend/api/test_models.py` | 测试请求模型（5个 Pydantic 类） |
| `backend/api/shared.py` | API 共享工具（get_vps_relay_url） |
| `backend/api/_test_shared.py` | 测试共享逻辑（锁、配置构建、日志捕获导入） |
| `backend/api/tests_ai.py` | AI 生成测试端点 |
| `backend/api/tests_upload.py` | YouTube 上传测试端点 |
| `backend/api/tests_tg_download.py` | TG 音频下载测试端点 |
| `backend/api/tests_bgm.py` | BGM 混音测试端点 |
| `hf_workers/shared.py` | HF Workers 共享工具（normalize_text_items, upsert_worker_stats） |

## 未改动

- monkey-patching 架构保留（podcast.py 注入机制不变）
- 核心 pipeline 流程不重写
- `backend/main.py` 的页面路由 async def 保留（仅渲染模板，无 DB 调用）
- books.py 的 service 层提取未执行（books.py 已恢复 + async→sync 修复，但未拆分 SQL 到 service 层）

---

# 架构评审 21 项整改（2026-12-16）

> 评审原文见会话记录；以下按评审编号记录落地情况。

## P0：安全与确定性

| # | 项目 | 落地内容 |
|---|------|----------|
| 1 | 中继/Worker 无鉴权 | 中继：`before_request` 统一校验 `X-Relay-Key`（`RELAY_API_KEY`，环境变量优先，回退 `global_settings.RELAY_API_KEY` 缓存 30s），面板 Cookie 改为 HMAC 签名令牌 + 登录限流；`/api/pipeline-config`、`/api/test-config` 下发 `RELAY_API_KEY`；中继调用 Worker 全部带鉴权头。Worker：同样校验 `X-Relay-Key`，面板改签名 Cookie 登录，回调/配置拉取带鉴权头。后端：`shared.relay_auth_headers()` 统一加到所有中继请求；`pipeline/config.py` 新增 `relay_headers()`，`tg_audio.py`/`youtube.py`/`runner.py` 调用中继时携带。 |
| 2 | 仓库硬编码凭据 | 移除 `pipeline/config.py`、`pipeline/ai_client.py`、`backend/config_schema.py`、`backend/api/books.py`、`docker/init-db.sql` 中的 AI Key / 远程库 DSN / 默认密码；`backend/settings.py` 的 `SECRET_KEY`、`APP_PASSWORD` 改为必须由环境变量注入；`/api/config/schema` 不再返回 secret 字段默认值；`docker-compose.yml` / `docker-compose.dev.yml` 用 `${VAR:?}` 强制 `.env` 提供；替换 relay compose 中的明文 DSN 与迁移指南中的密码示例。 |
| 3 | 端口与登录安全 | Web 登录加 5 次/5 分钟 IP 限流（中继面板同样）；Cookie 支持 `COOKIE_SECURE`（HTTPS 反代下开启 `Secure`）；`docker-compose.yml` 移除 web 对 `./pipeline` 的覆盖挂载并加 HEALTHCHECK；中继面板无密码时拒绝访问。说明：5432 仍需对 HF Worker 开放（Worker 直连数据库）、38080 需对 Worker 开放，两者已改为强鉴权/强密码策略。 |
| 4 | `process_split_part` UnboundLocalError | 把 `privacy/cat_id/sched_hours` 初始化移到 `if upload_result` 之前。 |
| 5 | `run_tasks` 崩溃恢复 | `task_service.recover_interrupted_tasks()` 启动时把遗留 `queued/running/stopping` 置 `failed` 并注明「服务重启中断」；`recover_interrupted_split_tasks` 仍负责可续跑分片恢复。 |
| 6 | HF 队列租约与幂等 | `hf_jobs.heartbeat_at` + Worker 心跳线程每 60s 续约（仅续约本 Worker 仍 processing 的任务）；中继 `_reset_stuck_jobs` 改为：按 `COALESCE(heartbeat_at, claimed_at, created_at)` 判定超时 → `retry_count+1` 改回 `pending`，超过 `max_job_retries`（默认 3）才置 `failed`，不再 DELETE；结果写回全部加栅栏（`status='processing' AND worker_id=...`）；迁移新增部分唯一索引 `uq_hf_jobs_active_book_channel(book_id, channel_name) WHERE pending/processing`；seed 去重按 `(book_id, channel_name)` 维度并 `ON CONFLICT DO NOTHING`。 |

## P1：流程修复

| # | 项目 | 落地内容 |
|---|------|----------|
| 7 | 手动执行污染排期 | `run_scheduled_task_now` → `_execute_scheduled_task(manual=True)`，`_record_manual_run_result` 只写日志字段，不改 `last_run_at/next_run_at`。 |
| 8 | 认领后崩溃丢调度 | `scheduled_tasks.claimed_at` 记录认领时间；启动时对 `next_run_at IS NULL AND claimed_at IS NOT NULL` 的启用任务立即补跑。 |
| 9 | 续跑与清理语义冲突 | `cleanup_book_dir_intermediate_files` 遇到 `pending_resume and not success` 直接返回，保留续跑所需中间产物。 |
| 10 | 中文文案当控制流 | 新增 `pipeline/stop.py`（`StopRequested`、`is_stop_signal`），`audio.py`/`deepfilter.py` 抛 `StopRequested`，`pipeline.py`/`task_service.py` 用 `is_stop_signal` 判断。 |
| 11 | 配置类型多份来源 | 新增 `pipeline/config_registry.py`（由 `backend/config_schema.py` 生成的 bool/int/float 键集合 + `coerce_config_value`），中继 `pipeline_config()` 改用注册表；`tests/test_config_registry.py` 校验两者一致防漂移。 |
| 12 | Worker 槽位竞态 | `_batch_loop` 在锁内完成「检查+预占槽位」，认领失败回滚；`process_batch` 的 `_batch_running` 检查与置位放进同一临界区。 |
| 13 | seed 两份实现 | 删除 `backend/api/tasks_hf.py` 中 `seed_jobs_direct` 的独立 SQL，改为转发中继 `/api/seed-jobs`；中继为唯一实现。 |
| 14 | `books.status` 并发丢更新 | 新增 `pipeline.db.append_book_status_flag_atomic`，pipeline/Worker/中继回调三处都改为单条 `UPDATE ... RETURNING` 原子追加。 |

## P2：工程化

| # | 项目 | 落地内容 |
|---|------|----------|
| 16 | 版本化迁移 | 新增 `migrations/001_baseline.sql`（幂等基线）+ `backend/migrations.py`（`schema_migrations` 表、校验和、事务内执行、失败终止启动）；`main.py` lifespan 改为调用 `run_migrations()`。 |
| 17 | 连接池 | 中继与 Worker 接入 `psycopg_pool.ConnectionPool`（池不可用时自动回退直连）；删除中继未使用的 `_conn_lock`；requirements 增加 `psycopg-pool`。 |
| 19 | 自动化测试 | 新增 `tests/`：配置注册表一致性、章节提取、分片计划、完成状态判定、停止信号、文本集合解析、cron/随机窗口调度等 16 条 pytest 单测。 |
| 21 | 部署一致性 | web 不再挂载 `./pipeline`（镜像内 COPY 为唯一来源）；web 增加 HEALTHCHECK；中继构建上下文改为仓库根并 COPY `pipeline/config_registry.py`；`.dockerignore` 放行 relay 构建输入。 |

**暂缓项（需单独排期，避免与本次生产部署耦合）**：15（pipeline 子进程隔离，需重做日志捕获与全局配置传递，改动面大）、18（指标/告警体系，本次已补充心跳与重试字段及日志）、20（超大文件拆分与 podcast monkey-patch 改显式 hook）。

## 新增/删除文件

| 文件 | 说明 |
|------|------|
| `pipeline/stop.py` | 停止信号异常与判定 |
| `pipeline/config_registry.py` | 配置键类型注册表（三方共用） |
| `backend/migrations.py` + `migrations/001_baseline.sql` | 版本化迁移 |
| `supabase_backup/ops.py` | B2 备份/校验/还原核心实现（Web 与 CLI 共用） |
| `tests/` | pytest 单元测试 |


## 整站冷恢复 + 中继配置纳入备份（2026-12-16 晚）

- `supabase_backup/ops.py`：B2 备份新增 `relay_config.json`（`relay-data` 卷内 `/data/relay_config.json`，优先 `docker exec` 读取、回退卷目录），写入 `manifest.json` 的 `config_files`；还原时写回运行中的中继容器（`docker cp` + `docker restart`），容器不存在则写入/创建 `relay-data` 卷（首次启动自动加载）。
- `supabase_backup/common.py`：新增可选配置 `VPS_RELAY_CONTAINER`（默认 `hf-vps-relay`）、`VPS_RELAY_CONFIG_PATH`（默认 `/data/relay_config.json`）。
- 新增 `scripts/disaster_recovery/cold_restore.sh` + `README.md`：新 VPS 上从 B2 一键冷恢复（预检 → venv 依赖 → `supabase_backup/.env` → 取最新备份 `.env` → 启动 PostgreSQL → 恢复数据库+配置 → 写入新 `BASE_URL` → 部署 → 同步 `global_settings.VPS_HOST/VPS_PASS` → 健康验收）。
- `scripts/deploy/git-server-deploy.sh`：源码变更检测纳入 `supabase_backup/` 与 `scripts/`。
- 实测：新备份 `20261216_142558` 含 `relay_config.json`（796 B）；`/api/b2-backup/verify` 9 项检查全 OK；`_restore_relay_config` 实测 `docker cp`+重启中继后 `scheduler_running=true`、worker_urls=t1/t2/t3、`/api/status` 200；卷路径映射 `audiobook_relay-data/_data/relay_config.json` 校验一致。

## 频道管理增强（2026-12-21）

- `channels.html`：分组栏新增「分组方式」选择器，支持「手动分组 / 按代理自动分组 / 按描述自动分组」，按代理或描述自动归类展示并记忆到浏览器本地（`channel_group_mode`）。
- `channel_detail.html`：手动 OAuth 授权弹窗新增「获取授权 URL」与「复制 URL」一键复制（含非 HTTPS 环境的 `execCommand` 兜底）；顶部新增「新建频道」按钮（跳转 `/channels?new=1` 自动打开新增弹窗）。
- 新建频道重复检测：`channel_service.create_channel` / `update_channel` 同时检查代理与描述重复（去首尾空白精确匹配），新增 `DuplicateChannelError`，API 返回 409 + `{message, duplicates:{proxy, description}}` 明细；前端弹窗列出重复频道（频道名/显示名/分组/代理/描述/OAuth/创建时间/详情链接），确认后可「仍然创建」。
- `base.html`：`api()` 抛错对象附带 `detail`，新增 `extractDuplicateDetail()` 辅助函数。
- 新增 `tests/test_channel_duplicates.py`（5 条单测），全部 57 条 pytest 通过。

## 新建频道：已存在配置弹出复用（2026-12-22）

- `channel_service.py`：重复检测字段由「代理 / 描述」扩展为「显示名 / 描述 / 代理」（`_DUP_FIELDS`，去首尾空白精确匹配；分组为共用归类不算重复）；`create_channel(..., reuse_from_channel=...)` 支持复用来源频道：允许与来源频道重复（其他频道重复仍需 `force=True`），未上传新 `client_secret` 时沿用来源频道，复制来源频道 `channel_configs`（剔除全局 Key），并强制 `YOUTUBE_CHANNEL_NAME` / `PROJECT_FLAG` 绑定新频道名、`YOUTUBE_UPLOAD_PROXIES` 同步为新代理。
- `api/channels.py` / `models/channel.py`：`ChannelCreate` 新增 `reuse_from_channel` 并透传；`list_channels` 返回 `has_client_secret`，重复明细行附带 `has_client_secret`。
- `channels.html`：新增频道表单的显示名 / 描述 / 代理 `onchange` 实时对比已有频道，命中即弹出「发现已存在的配置」窗口（隐藏新增弹窗避免叠加），展示匹配频道除频道名外的配置（显示名 / 分组 / 描述 / 代理 / OAuth client_secret 有无 / 频道运行配置预览），支持「复用配置」一键填入并记录 `reuse_from_channel`，表单顶部显示复用来源横幅（可取消复用）；服务端 409 同样进入该窗口，保留「仍然创建」。
- `tests/test_channel_duplicates.py`：新增 8 条用例（显示名重复、复用复制 secret 与配置、显式 secret 优先、来源频道不拦截但其他频道仍拦截、来源无配置回落默认值、来源不存在 / 复用自身报错），全部 65 条 pytest 通过。

## 复用 OAuth client_secret 的可见性增强（2026-12-22）

- 核实：复用创建的新频道（如 `粉笔书社` 复用 `街角书咖`）在数据库中 `channels.oauth_client_secret` 与来源频道完全一致——后端复制逻辑有效；原先前端文件选择框受浏览器限制无法自动填充文件，导致看起来「没有复用」。
- `channel_service.py`：`list_channels` 与重复明细新增 `oauth_client_id`（从 `oauth_client_secret` 的 `installed/web.client_id` 提取，非敏感）。
- `channels.html`：复用窗口的 OAuth 行展示 `client_id`；新增频道表单的 `OAuth client_secret.json` 下方提示区在选择复用后显示绿色「将沿用来源频道「X」的 client_secret.json（client_id：…），无需重新上传」；选择新文件时提示改用新文件；取消复用清空文件框与提示。
- `channel_detail.html`：频道信息卡新增「OAuth client_secret」一行，显示已配置/未配置及 `client_id`，便于创建后确认复用结果。

## 备份/恢复与当前代码对齐整改（2026-12-23）

- `supabase_backup/ops.py`：
  - 备份新增 `b2_schedule.json`（`backups/b2_schedule.json`，定时备份配置与上次结果），冷恢复后自动备份计划不再丢失。
  - `KEY_TABLES` 增加 `channel_runtime_settings`、`channel_view_snapshots`、`hf_worker_stats`；`CRITICAL_TABLES` 增加 `channel_runtime_settings`、`channel_view_snapshots`；表统计只查实际存在的表，兼容旧备份。
  - 恢复后若 Web 容器在运行，自动 `docker exec` 执行 `backend.migrations.run_migrations()` 补齐旧备份缺失迁移；Web 端 `_restore_job` 额外做一次进程内幂等迁移校验；清单记录 `db.applied_migrations` 与 `source.git_commit`，恢复前对比当前 `migrations/` 输出兼容性告警。
  - 恢复配置时：`.env` 校验必填键（含 `RELAY_API_KEY` / `RELAY_WEB_PASSWORD`），备份缺失的键用当前 VPS 值补齐；`docker-compose.yml` 以仓库版本为准，不一致时保留仓库版本并告警（防止旧备份回退 compose）；`b2_schedule.json` 写入 `backups/`。
  - `verify_backup` 对配置文件同时校验大小与 SHA256。
- `scripts/disaster_recovery/cold_restore.sh`：`.env` 校验补齐 `RELAY_API_KEY` / `RELAY_WEB_PASSWORD`；恢复后检查 `b2_schedule.json` 与 `pending_resume` 数量并提示 `output_data` 未备份。
- `backend/api/b2_backup.py`：恢复摘要包含 migrations/warnings；恢复后进程内迁移校验。
- 文档：更新 `supabase_backup/README.md`、`scripts/disaster_recovery/README.md`；`scripts/db_backup`、`scripts/data_migration`、`scripts/project_migration` README 标注 legacy 废弃。
- 新增 `tests/test_backup_restore_sync.py`（6 条纯逻辑单测）。

## 新建频道支持授权后自动获取/校验 YouTube 频道名（2026-12-30）

- 迁移 `007_oauth_auto_channel_name.sql`：`channels.youtube_channel_id`（记录绑定的 YouTube 频道 ID，用于重复添加检测）、`oauth_states.mode` / `oauth_states.payload`（预授权模式保存 `client_secret` / 代理 / 表单字段）。
- `oauth_service.py`：
  - 新增 `_fetch_youtube_channel_identity`（YouTube Data API `channels.list(part=snippet, mine=true)`，走频道代理 / 预授权代理），授权回调成功后获取授权账号的真实频道 ID 与标题。
  - 新增 pending 预授权流程（`start_pending_oauth` / `_complete_pending_oauth` / `handle_pending_manual_oauth`）：新建频道时频道名留空 → 先 OAuth 授权 → 回调后自动用真实频道标题创建频道（标题含空格或斜杠时规范化为 `_` / `-`，显示名保留原始标题），并自动创建定时任务。重复添加处理：先按 YouTube 频道 ID、再按频道名查重；同一个 YouTube 频道已存在时不重复创建，只更新已有频道凭证；同名但绑定另一个 YouTube 频道时中止并提示。
  - channel 模式授权回调后校验所填频道名与真实频道标题是否一致（`_verify_channel_name_against_youtube`）：不一致时返回 `name_mismatch / actual_title / suggested_name / conflict_channel`，并回填 `youtube_channel_id`。
- `api/oauth.py` / `main.py`：新增 `POST /api/oauth/start-pending`；`/callback` 与 `/manual-callback` 返回重定向参数（created / verified / name_mismatch / note 等）；`/oauth/success` 页支持展示提示、一键用实际频道名重命名或跳转已存在频道。
- `channels.html`：频道名可留空（按钮变为「授权并自动获取频道名」），新增授权 URL 弹窗（复制 / 手动粘贴回调 URL）；`channel_detail.html` 手动回调成功后跳转统一结果页。
- 新增 `tests/test_oauth_channel_identity.py`（18 条纯逻辑/模拟单测）。

## 频道名留空授权流程：重复配置前置校验、状态保留与历史频道 ID 回填（2026-12-30）

- `channel_service.py`：抽出 `find_new_channel_duplicates` / `has_duplicate_channels` / `format_duplicate_message`（原 `_format_duplicate_message` 保留别名），`create_channel` 与预授权流程共用同一套重复配置规则（复用来源频道时忽略其描述/代理重复，显示名仍严格校验）。
- `oauth_service.py`：
  - `start_pending_oauth`：发起授权前先做重复配置校验，重复且未确认 `force` 时抛 `DuplicateChannelError`（携带 `duplicates` 明细）→ 前端在**授权前**弹出「复用配置 / 仍然创建」窗口，避免授权码被消费后才报错；同时校验代理地址格式（`validate_proxy_url`，支持 socks4/4a/5/5h 与 http/https），避免坏代理拖到 token 交换阶段才报 `InvalidURL`。
  - `_complete_pending_oauth`：支持复用预授权会话里缓存的 `token`（换取成功后立即写回 `oauth_states.payload`，后续步骤失败可用同一回调 URL 重试而无需再换码）；成功后才删除 state（失败保留）；新建频道时传递 `force`。
  - `_exchange_code_for_token`：换取 token 失败（授权码已使用/过期等）统一转为中文提示的 `ValueError`。
- `api/oauth.py`：`start-pending` 支持 `force`，重复配置返回 409 `{message, duplicates}`；`/callback` 与 `/manual-callback` 的 400/500 均记录日志（含 state 前 8 位 / 频道名 / 具体错误）。
- `channels.html`：留空频道路径复用重复配置弹窗（「仍然创建」带着 `force=true` 继续发起授权）；授权弹窗内新增常驻错误提示条；文案适配留空频道名与手动粘贴回调 URL。
- 新增 `scripts/backfill_youtube_channel_ids.py`：为迁移 007 之前已授权的历史频道调用 YouTube API 回填 `channels.youtube_channel_id`（已在线上回填 71 个频道，全部唯一）；补录后按 YouTube 频道 ID 的精确去重对历史频道同样生效。
- `tests/test_oauth_channel_identity.py`：新增 6 条测试（重复配置拦截/force 放行/代理格式校验/缓存 token 复用/state 成功才删除），全套 218 条通过。

## 修正：留空频道名授权建频道仅要求频道名唯一（2026-12-30）

- 规则修正：新建频道唯一性约束**仅针对频道名**（`lower(btrim(channel_name))` 唯一索引 + `assert_channel_name_available` 兜底）；显示名、描述、代理等其他配置均允许与已有频道重复。
- `oauth_service.py`：`start_pending_oauth` 移除发起授权前的重复配置拦截（不再返回 409，也不再保存 `force`）；`_complete_pending_oauth` 新建频道固定传 `force=True`，解决「已从 YouTube 获取频道名「X」，但创建频道时检测到配置重复：代理/描述与频道「Y」重复」导致授权后建频道失败的问题。
- `channels.html`：留空频道名的预授权路径不再走「复用配置 / 仍然创建」重复弹窗；预授权弹窗补充唯一性规则说明「只有频道名需要唯一；显示名 / 描述 / 代理允许与已有频道重复」。
- `tests/test_oauth_channel_identity.py`：删除重复拦截 / force 放行两条旧测试，新增 `test_start_pending_oauth_allows_duplicate_config`，并在建频道用例中断言 `force=True`。

## 中继请求加固：连接类异常与网关 5xx 退避重试（2026-12-30）

- 事故：2026-12-30 10:19 UTC 任务 1095（竹影书廊/回话的艺术）执行到上传阶段时 VPS 中继容器重启窗口（10:19~10:26），`/yt-api/<channel>/token` Connection refused，Worker 直接判失败，音视频成果空耗一次重跑。
- `pipeline/youtube.py`：新增 `_relay_request_with_retry(method, url, log_prefix, **kwargs)`：`ConnectionError`/`Timeout` 与网关 502/503/504 退避重试，`RELAY_REQUEST_MAX_ATTEMPTS=5`、退避 3s/6s/12s/24s（封顶 30s，叠加 30% 抖动，最长约 45s）；4xx 与业务错误不重试；耗尽后抛出最后一次原异常，报错文案「请求 token 中继异常」保持不变。
- `_upload_via_youtube_relay` 的 `_fetch_token` 与 `_sync_playlist_via_relay` 改为走该重试封装（token 请求 + 播放列表同步两处中继调用）。
- `tests/test_relay_request_retry.py`：新增 5 条单测（连接异常重试后成功 / 耗尽后报错 / 502→200 重试 / 401 不重试 / token 报错文案保持）。

## 备份恢复加固：迁移失败自动回滚 + env 必填键补全 + 冷恢复回填提示（2026-12-30）

- `supabase_backup/ops.py`：
  - `_run_migrations_on_vps` 迁移失败（rc≠0、结果缺失或无法解析）由只记 WARN 改为抛出 `RuntimeError`；`do_restore` 在恢复后迁移失败时自动用恢复前快照回滚数据库并报错中止（回滚失败则报错并给出快照路径），不再把迁移失败的恢复标记为成功。
  - `REQUIRED_ENV_KEYS` 由 5 个扩为 8 个，新增 `BASE_URL`、`WORKER_URLS`、`COOKIE_SECURE`（就地恢复时缺失/为空用当前 VPS `.env` 的值补齐）。
- `backend/api/b2_backup.py`：`_restore_job` 进程内迁移校验失败改为抛错（任务失败而非仅 WARN）；`finally` 中统一重置数据库连接池（成功、失败或回滚都重置）。
- `scripts/disaster_recovery/cold_restore.sh`：备份 `.env` 对 `BASE_URL`/`WORKER_URLS`/`COOKIE_SECURE` 缺失给出告警（不阻断，仍硬性校验 5 个核心键）；验收段新增 `channels.youtube_channel_id` 空值检测，提示恢复早于 007 的备份后重跑 `scripts/backfill_youtube_channel_ids.py`。
- 文档：`supabase_backup/README.md`、`scripts/disaster_recovery/README.md` 同步迁移失败回滚、8 个 env 键、007 数据回填注意事项。
- 测试：`tests/test_backup_restore_sync.py` 新增 8 条（8 键补齐、迁移函数失败/未返回结果/成功/未运行、恢复迁移失败回滚成功与回滚失败）。

## 数据库连接池加固：取连接超时放宽至 45s、PoolTimeout 纳入重试、3 次退避尝试（2026-12-31）

- 事故：2026-12-31 10:51~10:52（GMT+8）VPS 部署重建容器，PostgreSQL 停约 49 秒；任务 1209（琥珀书厅/李白传）恰在保存断点状态时撞上，旧代码连接池取连接超时仅 10s 且不重试 `PoolTimeout`，直接报「写入数据库断点状态失败 ... couldn't get a connection after 10.00 sec」，AI 封面/SEO 成果白费、任务失败。
- `pipeline/db.py`：`_POOL_TIMEOUT` 10 → 45 秒；`_is_transient_connection_error` 将 `psycopg_pool.PoolTimeout` 视为可重试的基础设施瞬断；`_run_db_operation` 由「重试 1 次」改为最多 3 次尝试，退避 2s / 5s；连接池继续保留 `check=ConnectionPool.check_connection` 取出探活。
- `tests/test_db_resilience.py`：补 `PoolTimeout` 可重试、3 次尝试 + 退避序列、超时阈值 ≥30s 等断言（12 条通过）。

## 新增频道「描述」支持点击选择上次填写内容（2026-12-31）

- `backend/templates/channels.html`：
  - 新增频道弹窗的描述字段右上角新增「上次填写」下拉按钮（`#btn-desc-history` / `#ch-desc-history-menu`），点击展开候选列表，点击某条即填入描述框并自动触发原有复用配置检测（`onAddConfigChange`）。
  - 历史记录存 `localStorage` 键 `channel_desc_history`：最多保留 10 条、去重、最新在前；描述失焦变更、提交创建（含留空频道名走 OAuth 预授权）与创建成功时记录，选用的候选自动置顶。
  - 候选除本机历史记录外，还合并已有频道的描述（去重、当前输入不重复列出，最多 20 条，历史项标注「上次填写」、频道描述标注「已有频道」）。
  - 新增 `_loadDescHistory` / `_saveDescHistory` / `_renderDescHistoryMenu` / `pickDescCandidate`；下拉在 `show.bs.dropdown` 时刷新候选。

## 冷恢复补写中继公网地址（RELAY_PUBLIC_HOST/URL）（2027-01-01）

- 背景：中继接入 GitHub Actions 溢出扩容后，面板「一键写入 Actions Secrets」用 `RELAY_PUBLIC_HOST`/`RELAY_PUBLIC_URL` 拼 `POSTGRES_DSN` 与 `VPS_RELAY_URL`；`docker-compose.yml` 的默认值与中继代码 `_GH_DEFAULT_PUBLIC_HOST` 均写死旧机 `202.93.4.34`，而 `cold_restore.sh` 原本只重写 `BASE_URL`，新 VPS 冷恢复后会把旧机地址写进各 fork 的 Actions Secrets。
- `scripts/disaster_recovery/cold_restore.sh`：
  - 还原后除 `BASE_URL` 外补写 `RELAY_PUBLIC_HOST=<新公网 IP>`、`RELAY_PUBLIC_URL=http://<新公网 IP>:38080` 到 `.env`（compose 以 `${VAR:-默认}` 读取，写入即生效）。
  - 验收段新增：对比中继容器内 `RELAY_PUBLIC_HOST` 与当前公网 IP，不一致则告警并给出修正后重建中继容器的命令。
  - 结尾「仍需手动确认」新增第 5 条：各 fork 的 Actions Secrets 在 GitHub 侧、不在 B2 备份内，新机需在中继面板逐账号点「配置Secrets」。
- 文档：`scripts/disaster_recovery/README.md` 更新「不会由冷恢复自动拿回的」清单、步骤 7/8 与「恢复后手动确认」第 7 条（GH Secrets 重写；备份早于该功能时 `relay_config.json` 为 v4 需重新开启扩容并添加账号）。
- 测试：`tests/test_backup_restore_sync.py` 新增 `test_cold_restore_writes_relay_public_host_for_new_vps`（断言脚本写入两键且 compose 以 `${VAR:-默认}` 读取），该文件 15 passed。

## 冷恢复补写中继公网地址（RELAY_PUBLIC_HOST/URL）（2027-01-01）

- 背景：中继接入 GitHub Actions 溢出扩容后，面板「一键写入 Actions Secrets」用 `RELAY_PUBLIC_HOST`/`RELAY_PUBLIC_URL` 拼 `POSTGRES_DSN` 与 `VPS_RELAY_URL`；`docker-compose.yml` 的默认值与中继代码 `_GH_DEFAULT_PUBLIC_HOST` 均写死旧机 `202.93.4.34`，而 `cold_restore.sh` 原本只重写 `BASE_URL`，新 VPS 冷恢复后会把旧机地址写进各 fork 的 Actions Secrets。
- `scripts/disaster_recovery/cold_restore.sh`：
  - 还原后除 `BASE_URL` 外补写 `RELAY_PUBLIC_HOST=<新公网 IP>`、`RELAY_PUBLIC_URL=http://<新公网 IP>:38080` 到 `.env`（compose 以 `${VAR:-默认}` 读取，写入即生效）。
  - 验收段新增：对比中继容器内 `RELAY_PUBLIC_HOST` 与当前公网 IP，不一致则告警并给出修正后重建中继容器的命令。
  - 结尾「仍需手动确认」新增第 5 条：各 fork 的 Actions Secrets 在 GitHub 侧、不在 B2 备份内，新机需在中继面板逐账号点「配置Secrets」。
- 文档：`scripts/disaster_recovery/README.md` 更新「不会由冷恢复自动拿回的」清单、步骤 7/8 与「恢复后手动确认」第 7 条（GH Secrets 重写；备份早于该功能时 `relay_config.json` 为 v4 需重新开启扩容并添加账号）。
- 测试：`tests/test_backup_restore_sync.py` 新增 `test_cold_restore_writes_relay_public_host_for_new_vps`（断言脚本写入两键且 compose 以 `${VAR:-默认}` 读取），该文件 15 passed。
