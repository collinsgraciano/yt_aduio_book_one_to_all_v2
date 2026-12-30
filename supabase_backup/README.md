# B2 云备份与还原系统

把本项目的 PostgreSQL 数据库与关键配置文件备份到 [Backblaze B2](https://www.backblaze.com/cloud-storage)（S3 兼容 API），并支持**校验 → 安全还原 → 自动回滚**的完整还原流程。

同一套核心逻辑（`ops.py`）同时供 Web 管理页与命令行使用。

## 两种使用方式

1. **Web 界面（推荐）**：登录后台 → 侧边栏「数据备份」→ 填写 B2 / VPS 配置 → 「马上备份」「校验」「恢复」「删除」，并可开启定时自动备份，查看历史操作记录
2. **命令行**：见下方「命令行用法」

## 文件说明

```
supabase_backup/
├── common.py          # 配置加载（.env / Web 全局设置）、SSH/SFTP、B2 流式上传下载、dump 完整性检查、清单解析
├── ops.py             # 核心实现：do_backup / verify_backup / do_restore（Web 与 CLI 共用）
├── backup.py          # CLI：备份、verify、list、download、clean
├── restore.py         # CLI：恢复（默认还原数据库+配置，可 --db-only / --config-only / --force）
├── requirements.txt   # Python 依赖（boto3、paramiko）
└── README.md          # 本文件
```

## 备份内容（每次备份一个时间戳目录 `<YYYYMMDD_HHMMSS>/`）

| 文件 | 说明 |
|------|------|
| `db_dump.sql.gz` | `pg_dump --clean --if-exists` 全库导出（经 SSH 管道 `gzip` 压缩） |
| `.env` | VPS 项目 `.env`（如存在） |
| `docker-compose.yml` | VPS 项目 compose 文件（如存在） |
| `relay_config.json` | HF 中继运行配置（`relay-data` 卷内，含 `worker_urls`、调度器开关、`worker_slots` 等；容器读取优先，回退卷文件） |
| `b2_schedule.json` | 定时备份配置与上次执行结果（宿主机 `backups/b2_schedule.json`，恢复后定时备份不会丢失） |
| `manifest.json` | **最后上传**的清单：SHA256、大小、表行数摘要、已应用迁移列表、源码 git commit、创建时间、`version: 3` |

`manifest.json` 是原子提交标志：只有它上传成功，这份备份才算完整；任何一步失败都会清理半成品目录。

## 还原流程（`ops.do_restore`）

1. **校验备份**：下载 `db_dump.sql.gz` → 核对清单中的大小与 SHA256 → `gzip -t` → 解压检查 SQL 结构（`CREATE TABLE`、结束标记、关键表存在）；配置文件同样校验大小与 SHA256。校验不通过**绝不触碰数据库**
2. **检查运行中任务与迁移兼容性**：`run_tasks` 中有 queued/running/stopping 任务时默认中止（Web 端勾选「强制恢复」可忽略）；对比清单中的 `db.applied_migrations` 与当前代码 `migrations/`，备份较早时提示恢复后将自动补跑迁移
3. **恢复前安全快照**：在 VPS 上用 `pg_dump` 现库生成 `pre_restore_<ts>.sql.gz` 存到 `/root/audiobook_restore_snapshots`（保留最近 3 份），并核对非空；快照失败即中止
4. **上传并核对**：把备份 dump 上传到 VPS 临时目录并校验远端 SHA256
5. **单事务恢复**：`psql -v ON_ERROR_STOP=1 --single-transaction` 导入，任何 SQL 错误整体回滚
6. **恢复后行数核对**：逐表对比备份清单与现库行数（覆盖 `channel_runtime_settings`、`channel_view_snapshots` 等近期新增业务表）；核心表缺失/为空时**自动用刚才的快照回滚**并报错
7. **恢复后自动迁移**：若 Web 容器在运行，调用 `docker exec ... python -c "from backend.migrations import run_migrations..."` 补齐恢复旧备份后缺失的迁移；**迁移失败（例如恢复 005 之前的旧备份、数据中存在大小写重名频道导致唯一索引创建失败）按恢复失败处理，自动用恢复前快照回滚并报错**；Web 未运行（如冷恢复部署前）则跳过，由 Web 启动时自动执行。Web 端恢复还会在进程内幂等校验一次迁移，校验失败同样报错
8. **配置还原**（非 `--db-only` 时）：原文件先备份为 `.bak_<ts>`，再原子替换；`.env` 校验 8 个必填键（`POSTGRES_PASSWORD` / `SECRET_KEY` / `APP_PASSWORD` / `RELAY_API_KEY` / `RELAY_WEB_PASSWORD` / `BASE_URL` / `WORKER_URLS` / `COOKIE_SECURE`）并用当前 VPS 的值补齐缺失项；`docker-compose.yml` 以仓库版本为准（与仓库不一致时保留仓库版本并告警，防止旧备份回退 compose）；`b2_schedule.json` 写回 `backups/`；`relay_config.json` 写回中继容器（运行中则 `docker restart` 生效），容器不存在时写入 `relay-data` 卷（首次启动自动加载）
9. 还原成功、失败或已回滚后 Web 端都会自动重置数据库连接池

> **数据回填注意**：恢复 2026-12-30 之前（缺少 migration `007_oauth_auto_channel_name`）的备份后，`channels.youtube_channel_id` 列会由迁移补出，但历史频道的 ID 不会自动回填（按 YouTube 账号精确查重暂不可用）。请在 Web 容器内重跑 `scripts/backfill_youtube_channel_ids.py`（冷恢复脚本验收段会检测到空值并打印命令）。

> 整站冷恢复（VPS 完全损毁、只剩 GitHub + B2）：```bash scripts/disaster_recovery/cold_restore.sh ...```，说明见 [scripts/disaster_recovery/README.md](../scripts/disaster_recovery/README.md)。

## 定时备份

- Web 端「定时备份」页设置间隔小时数 / 保留份数，写入 `/schedule` 状态文件（VPS 端持久化），后台线程每 30s 检查一次
- 记录 `next_run / last_attempt / last_status / last_message / last_folder`，刷新页面或重启后仍能看到上次结果与日志
- 只创建时间戳命名的目录才会被清理逻辑纳入「保留最近 N 份」；失败备份会立即清理半成品

## 命令行用法

在项目根目录执行（需能读取 `.env` 或环境变量中的 B2 / VPS 配置）：

```bash
# 立即备份
python -m supabase_backup.backup backup --keep 2

# 校验某份备份（不还原）
python -m supabase_backup.backup verify --folder 20261216_092450

# 列出备份（显示清单中的表行数、创建时间）
python -m supabase_backup.backup list

# 下载备份到本地
python -m supabase_backup.backup download --folder 20261216_092450 --output ./downloads

# 还原（数据库 + 配置；--db-only / --config-only 可限定范围；--force 忽略运行中任务）
python -m supabase_backup.restore --folder 20261216_092450 --force --db-only
```

## 需要的配置项

存于 VPS 数据库 `global_settings`（Web 端「数据备份」页填写）或 `.env` / 环境变量：

| 配置 | 说明 |
|------|------|
| `B2_ENDPOINT` / `B2_ACCESS_KEY_ID` / `B2_SECRET_ACCESS_KEY` / `B2_BUCKET` | B2 S3 兼容接入信息 |
| `VPS_HOST` / `VPS_PORT` / `VPS_USER` / `VPS_PASS` | SSH 登录 VPS（用于 pg_dump / psql） |
| `VPS_CONTAINER` | 运行 PostgreSQL 的容器名（默认 `audiobook_postgres`） |
| `VPS_DB_USER` / `VPS_DB_NAME` | 数据库用户（默认 `audiobook_app`）与库名（默认 `audiobook`） |
| `VPS_PROJECT_DIR` | VPS 项目目录（默认 `/root/audiobook`，用于定位 `.env` 与 `docker-compose.yml`） |
| `VPS_SNAPSHOT_DIR` | 恢复前快照目录（默认 `/root/audiobook_restore_snapshots`） |
| `VPS_RELAY_CONTAINER` | 中继容器名（可选，默认 `hf-vps-relay`） |
| `VPS_RELAY_CONFIG_PATH` | 容器内中继配置文件路径（可选，默认 `/data/relay_config.json`） |
| `VPS_WEB_CONTAINER` | Web 容器名（可选，默认 `audiobook_web`；恢复后即时执行迁移用） |
| `BACKUP_KEEP` | 保留最近 N 份备份（代码默认 7，线上当前配置为 2） |

> 安全提示：`global_settings` 中的 B2 / VPS 凭据属于敏感信息，请勿提交到 Git；仓库内不再保留任何默认 IP / 密码 / bucket 名称。
