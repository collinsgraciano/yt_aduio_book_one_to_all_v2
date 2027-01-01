# 整站冷恢复（B2 → 新 VPS）

源 VPS 完全损毁/重装时，用 GitHub 代码 + B2 最新备份在新 VPS 上一键重建站点。

## 适用前提

- 新 VPS 已安装 Docker + Docker Compose 插件 + python3 + git，可访问 GitHub 与 Backblaze B2
- 有 B2 的 S3 接入凭据（Endpoint、Key ID、App Key、Bucket 名）；旧 VPS 没了就去 Backblaze 控制台重新获取/新建
- 新 VPS root 允许密码 SSH 登录（脚本经 `127.0.0.1` 自连执行 `docker exec` 还原）
- 磁盘剩余 ≥ 3 GB；端口 `59386`、`38080` 可访问（`5432` 不建议公网开放）

**不会由冷恢复自动拿回的**：`output_data` 卷音频输出（不在 B2 备份内，含断点续跑中间产物）、`/root/.config/rclone`、各 fork 仓库的 GitHub Actions Secrets（`POSTGRES_DSN`/`VPS_RELAY_URL`/`RELAY_API_KEY`，需在中继面板逐账号点「配置Secrets」重写）；`data/music`、`data/deepfilter` 会由部署脚本自动重新下载。定时备份计划 `backups/b2_schedule.json` 自 2026-12-23 起纳入 B2 备份；恢复更早的旧备份时会回落到默认关闭，需在网页重新开启。恢复 2026-12-30 之前（缺少 migration 007）的备份时，`channels.youtube_channel_id` 列会由迁移补出但历史数据不会自动回填，验收段会检测空值并提示重跑 `scripts/backfill_youtube_channel_ids.py`。

## 用法

```bash
git clone https://github.com/collinsgraciano/yt_aduio_book_one_to_all_v2.git /root/audiobook
cd /root/audiobook

bash scripts/disaster_recovery/cold_restore.sh \
  --b2-endpoint s3.us-east-005.backblazeb2.com \
  --b2-key-id <KEY_ID> \
  --b2-key <APP_KEY> \
  --b2-bucket 20293434-audiobook-backups \
  --vps-pass '<新 VPS root 密码>' \
  --public-ip <新 VPS 公网 IP>
```

- `--backup-id 20261216_095548`：指定备份目录；不传则取最新（`restore.py list` 第一条）
- `--base-url http://IP:59386`：新站点地址；不传默认 `http://<public-ip>:59386`
- `--skip-deploy`：只恢复数据库与配置，不构建启动服务
- `--yes`：跳过确认

参数也支持同名环境变量（`B2_ENDPOINT`、`B2_ACCESS_KEY_ID`、`B2_SECRET_ACCESS_KEY`、`B2_BUCKET`、`VPS_PASS`、`PUBLIC_IP`），或预先写入 `supabase_backup/.env`。

## 脚本步骤

1. 预检 Docker/Compose/python3/git/磁盘
2. 创建 `.venv` 并安装 `supabase_backup/requirements.txt`（boto3、paramiko）
3. 写入/补齐 `supabase_backup/.env`（B2 凭据 + `VPS_HOST=127.0.0.1` 等），并校验 SSH 自连
4. 取最新备份目录，仅下载 `.env`（避免 304MB dump 重复下载）并校验关键键存在（硬性：`POSTGRES_PASSWORD` / `SECRET_KEY` / `APP_PASSWORD` / `RELAY_API_KEY` / `RELAY_WEB_PASSWORD`；`BASE_URL` / `WORKER_URLS` / `COOKIE_SECURE` 缺失仅告警，由脚本重写 BASE_URL 或默认值/`relay_config.json` 兜底）
5. `docker compose up -d postgres` 等待就绪
6. `restore.py restore <id> --force`：校验 SHA256 → 生成空库快照 → 单事务导入 → 逐表行数核对 → 还原 `.env`（必填键缺失时用现值补齐）、`b2_schedule.json`、`relay_config.json`（`docker-compose.yml` 以仓库版本为准，不一致不覆盖）；若恢复后自动迁移失败会回滚到恢复前快照并报错中止
7. 重写 `BASE_URL` 为新站点地址，并写入 `RELAY_PUBLIC_HOST=<新IP>`、`RELAY_PUBLIC_URL=http://<新IP>:38080`（compose 默认值写死为旧机 `202.93.4.34`，不覆盖会导致中继面板「一键写入 Actions Secrets」把旧 VPS 地址写进 fork）；`docker-compose.yml` 若与仓库不同切回仓库版本；执行 `scripts/deploy/git-server-deploy.sh`（Web 启动时自动执行未应用的数据库迁移；启动迁移失败会导致部署失败）
8. 把 `global_settings.VPS_HOST/VPS_PASS` 更新为新机；验收 Web 健康、中继（带 `X-Relay-Key`）、`relay_config.json` 加载、中继 `RELAY_PUBLIC_HOST` 是否等于本机公网 IP、定时备份配置与表行数；若存在 `pending_resume` 续跑状态或 `youtube_channel_id` 未回填频道会提示（`output_data` 未备份，需人工确认）

## 恢复后手动确认

1. Google Cloud Console → OAuth 客户端添加 `http://<新IP>:59386/api/oauth/callback`
2. 登录 Web（`.env` 的 `APP_PASSWORD`）与中继面板（`.env` 的 `RELAY_WEB_PASSWORD`）
3. Web「数据备份」页手动备份一次并校验，确认新链路可用；确认「定时备份」配置是否已随 `b2_schedule.json` 恢复（旧备份不含该文件时需手动重新开启）
4. 确认三个 HF Space 在线（其 `RELAY_API_KEY` Secret 应与 `.env` 一致）
5. 若提示存在 `pending_resume` 续跑状态：`output_data` 卷不在 B2 备份内，请先到 Web 核对/清理对应断点状态再重新执行任务
6. 若提示 `youtube_channel_id` 未回填：按提示在 Web 容器内重跑 `scripts/backfill_youtube_channel_ids.py`（或等 Web 端手动备份一次后再观察）
7. 若启用了 GitHub Actions 溢出扩容（`relay_config.json` 含 `gh_accounts`）：各 fork 仓库的 Actions Secrets（`POSTGRES_DSN`/`VPS_RELAY_URL`/`RELAY_API_KEY`）存在 GitHub 侧、不在 B2 备份内，需到中继面板对每个账号点一次「配置Secrets」重新写入（使用本机公网地址）；若备份早于该功能（`relay_config.json` 为 v4），还需在面板重新开启扩容并重新添加账号

## 其他方式

- 若新 VPS 禁用了 root 密码 SSH 登录：在你本机克隆仓库并配置 `supabase_backup/.env`（`VPS_HOST=<新 VPS 公网 IP>`），按 [supabase_backup/README.md](../../supabase_backup/README.md) 用 `restore.py` 恢复，再在新 VPS 执行部署脚本。
- 在运行中的 VPS 上做「数据库/配置还原」用 Web「数据备份」页或 `python supabase_backup/restore.py restore ...`，不必用本脚本。
