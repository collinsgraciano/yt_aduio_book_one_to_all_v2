# 项目迁移指南

> **⚠️ 已废弃（legacy，仅保留作历史参考）**：现行整站迁移/灾备请使用
> [scripts/disaster_recovery/README.md](../disaster_recovery/README.md)（B2 最新备份 + GitHub 代码一键冷恢复），
> 本目录旧的全量迁移脚本不再作为主流程维护（未包含后续新增的 relay_config 运行配置、b2_schedule 等）。

## 1. 概述

将完整项目从源 VPS 迁移到目标 VPS，**替换**目标 VPS 上的整个项目和数据库。

### 迁移内容

| 内容 | 说明 | 必须 |
|------|------|------|
| PostgreSQL 数据库 | 全部表结构 + 全部数据 | ✅ |
| .env 配置文件 | `SECRET_KEY`、`POSTGRES_PASSWORD`、`BASE_URL` 等 | ✅ |
| relay-data 卷 | HF 中继配置（`relay_config.json`） | ✅ |
| output_data 卷 | 生成的音频输出文件 | 可选（可能很大） |

### 不迁移的内容

| 内容 | 说明 |
|------|------|
| 源代码 | 目标 VPS 通过 `git clone` / `git pull` 获取 |
| DeepFilter 二进制 | 部署脚本自动下载到 `data/deepfilter/` |
| BGM 音乐库 | 部署脚本自动下载到 `data/music/` |

### 关键注意事项

- **`SECRET_KEY` 必须一致**：数据库中 `channels.oauth_client_secret` 等敏感数据使用 `SECRET_KEY` 加密，迁移后必须使用源 VPS 的 `SECRET_KEY`，否则加密数据无法解密。通过复制 `.env` 自动保证。
- **`POSTGRES_PASSWORD` 必须一致**：通过复制 `.env` 自动保证。
- **`BASE_URL` 需要更新**：VPS IP 变更后，需修改 `.env` 中的 `BASE_URL` 并更新 Google Cloud Console 中的 OAuth 重定向 URI。
- **YouTube OAuth Token 可继续使用**：`youtube_credentials` 表中的 `refresh_token` 不依赖回调地址，迁移后仍可正常刷新。
- **新 OAuth 授权需更新回调地址**：如需重新授权频道，必须先更新 Google Cloud Console 中的重定向 URI。

---

## 2. 前置条件

### 源 VPS

- 项目正常运行
- Docker + Docker Compose 已安装
- PostgreSQL 容器（`audiobook_postgres`）正在运行

### 目标 VPS

- Docker + Docker Compose 已安装
- 已克隆项目仓库（`git clone`）
- 有足够的磁盘空间（至少 5GB，含输出文件则更多）
- 端口 59386（Web）、38080（中继）、5432（PostgreSQL）未被占用

---

## 3. 迁移步骤

### 步骤 1：在源 VPS 上导出

SSH 登录源 VPS：

```bash
cd /root/audiobook

# 导出（不含音频输出文件，推荐）
bash scripts/project_migration/project_export.sh

# 或导出（含音频输出文件，文件可能很大）
bash scripts/project_migration/project_export.sh --with-output

# 或导出到指定目录
bash scripts/project_migration/project_export.sh /tmp --with-output
```

脚本执行流程：

```
[1/5] 数据库备份        → db_backup.sql.gz（表结构 + 全部数据）
[2/5] 导出 .env 配置    → env_backup
[3/5] 导出 relay-data   → relay_data.tar.gz
[4/5] 导出 output_data  → output_data.tar.gz（仅 --with-output）
[5/5] 创建迁移包        → migration_bundle_YYYYMMDD_HHMMSS.tar.gz
```

输出示例：

```
═══════════════════════════════════════════════════
  项目迁移导出
  时间: 2026-07-21 12:00:00
  主机: vps-a
  含音频输出: 否
═══════════════════════════════════════════════════
[1/5] 数据库备份...
[OK] 数据库备份完成: 15M
[INFO] 表行数统计:
  audiobook_chapters = 5678
  books = 1234
  channel_configs = 3
  channels = 3
  ...
[2/5] 导出 .env 配置...
[OK] .env 已导出
[3/5] 导出 relay-data 卷...
[OK] relay-data 导出完成: 4.0K
[4/5] 跳过 output_data 卷
[5/5] 创建迁移包...
═══════════════════════════════════════════════════
  导出完成
  迁移包: backups/migration_bundle_20260721_120000.tar.gz
  大小:   15M
═══════════════════════════════════════════════════
```

### 步骤 2：传输迁移包到目标 VPS

```bash
# 方法 1：从源 VPS 推送
scp /root/audiobook/backups/migration_bundle_20260721_120000.tar.gz root@TARGET_VPS_IP:/root/audiobook/

# 方法 2：在目标 VPS 上拉取
scp root@SOURCE_VPS_IP:/root/audiobook/backups/migration_bundle_20260721_120000.tar.gz /root/audiobook/

# 方法 3：大文件用 rsync（支持断点续传）
rsync -avP --partial /root/audiobook/backups/migration_bundle_20260721_120000.tar.gz root@TARGET_VPS_IP:/root/audiobook/
```

> 如果目标 VPS 尚未克隆仓库，先执行：
> ```bash
> git clone https://github.com/YOUR_USER/YOUR_REPO.git /root/audiobook
> ```

### 步骤 3：在目标 VPS 上导入

SSH 登录目标 VPS：

```bash
cd /root/audiobook

# 确保代码是最新的
git pull

# 执行导入（会提示确认）
bash scripts/project_migration/project_import.sh migration_bundle_20260721_120000.tar.gz

# 或跳过确认提示（自动化场景）
bash scripts/project_migration/project_import.sh migration_bundle_20260721_120000.tar.gz --force
```

脚本执行流程：

```
[1/9] 解包迁移包
[2/9] 恢复 .env 配置（自动备份现有 .env）
[3/9] 清理旧环境（docker-compose down -v）
[4/9] 构建并启动服务（首次约 5-10 分钟）
[5/9] 等待 PostgreSQL 就绪
[6/9] 恢复数据库（DROP + CREATE + 导入）
[7/9] 恢复 relay-data 卷
[8/9] 恢复 output_data 卷（如包含）
[9/9] 启动服务并验证
```

输出示例：

```
═══════════════════════════════════════════════════
  项目迁移导入
  时间: 2026-07-21 13:00:00
  主机: vps-b
  迁移包: migration_bundle_20260721_120000.tar.gz
═══════════════════════════════════════════════════
[1/9] 解包迁移包...
[OK] 解包完成
[2/9] 恢复 .env 配置...
[OK] .env 已恢复
[3/9] 清理旧环境...
[OK] 旧环境已清理
[4/9] 构建并启动服务...
[5/9] 等待 PostgreSQL 就绪...
[OK] PostgreSQL 已就绪
[6/9] 恢复数据库...
[OK] 数据库恢复完成
[7/9] 恢复 relay-data 卷...
[OK] relay-data 恢复完成
[8/9] 恢复 output_data 卷...
[INFO] 迁移包中无 output_data.tar.gz，跳过
[9/9] 启动服务并验证...
[OK] Web 服务就绪
[OK] HF 中继调度器就绪
═══════════════════════════════════════════════════
  迁移导入完成
═══════════════════════════════════════════════════
```

---

## 4. 迁移后配置

### 4.1 修改 BASE_URL

VPS IP 变更后，必须更新 `BASE_URL`：

```bash
cd /root/audiobook
nano .env
```

修改这一行：

```env
BASE_URL=http://NEW_VPS_IP:59386
```

### 4.2 更新 Google Cloud Console OAuth 重定向 URI

1. 访问 [Google Cloud Console](https://console.cloud.google.com/apis/credentials)
2. 进入 **APIs & Services** → **Credentials**
3. 编辑你的 OAuth 2.0 Client ID
4. 在「授权重定向 URI」中添加：

```
http://NEW_VPS_IP:59386/api/oauth/callback
```

5. 保存

> 旧的 URI 可以保留不删，不影响使用。

### 4.3 重启服务

```bash
cd /root/audiobook
docker-compose restart web
```

### 4.4 停止源 VPS 的服务（推荐）

为避免两台 VPS 同时运行导致冲突（如同时连接 HF Worker），建议停止源 VPS 的服务：

```bash
# 在源 VPS 上执行
cd /root/audiobook
docker-compose down
```

---

## 5. 验证清单

迁移完成后，逐项检查：

- [ ] **Web 界面可访问**：浏览器打开 `http://NEW_VPS_IP:59386`
- [ ] **HF 中继面板可访问**：浏览器打开 `http://NEW_VPS_IP:38080`
- [ ] **数据库表行数一致**：导入脚本输出的表行数与源 VPS 一致
- [ ] **YouTube 频道 OAuth 状态正常**：在 Web 界面「频道管理」中检查授权状态
- [ ] **全局设置完整**：在 Web 界面「设置」中检查 `TG_BOT_TOKEN`、`AI_API_BASE_URL`、`AI_API_KEY` 等
- [ ] **HF 中继 Worker 配置**：检查中继面板的 Worker URL 配置是否正确
- [ ] **测试运行任务**：选择一本书，运行完整流水线，确认各环节正常

### 验证命令

```bash
# 查看服务状态
docker-compose ps

# 查看数据库表行数
docker exec audiobook_postgres psql -U audiobook_app -d audiobook -c "
    SELECT relname AS table_name, n_live_tup AS row_count
    FROM pg_stat_user_tables
    ORDER BY n_live_tup DESC;
"

# 检查 YouTube 凭证
docker exec audiobook_postgres psql -U audiobook_app -d audiobook -c "
    SELECT channel_name, updated_at FROM youtube_credentials;
"

# 检查频道注册
docker exec audiobook_postgres psql -U audiobook_app -d audiobook -c "
    SELECT channel_name, display_name, oauth_status FROM channels;
"

# 检查全局设置
docker exec audiobook_postgres psql -U audiobook_app -d audiobook -c "
    SELECT setting_key, CASE WHEN is_secret THEN '***' ELSE setting_value END AS value
    FROM global_settings ORDER BY setting_key;
"

# 查看 Web 服务日志
docker-compose logs --tail 30 web

# 查看中继服务日志
docker-compose logs --tail 30 vps-relay
```

---

## 6. 迁移包结构说明

```
migration_bundle_YYYYMMDD_HHMMSS.tar.gz
├── db_backup.sql.gz        # 数据库完整备份（表结构 + 全部数据）
├── env_backup              # .env 配置文件
├── relay_data.tar.gz       # relay-data 卷内容（HF 中继配置）
├── output_data.tar.gz      # output_data 卷内容（可选，音频文件）
└── manifest.txt            # 迁移清单（时间戳、主机名、表行数）
```

`manifest.txt` 示例：

```
MIGRATION_VERSION=1.0
EXPORT_TIMESTAMP=20260721_120000
SOURCE_HOSTNAME=vps-a
INCLUDE_OUTPUT_DATA=false

TABLE_COUNTS_BEGIN
audiobook_chapters = 5678
books = 1234
channel_configs = 3
channels = 3
global_settings = 7
hf_jobs = 0
hf_worker_stats = 2
run_tasks = 56
youtube_credentials = 3
TABLE_COUNTS_END
```

---

## 7. 回滚方案

### 场景 1：迁移失败，目标 VPS 需恢复到迁移前状态

导入脚本在恢复 `.env` 前会自动备份现有 `.env`：

```bash
cd /root/audiobook

# 恢复 .env 备份
cp .env.bak_YYYYMMDD_HHMMSS .env

# 重启服务
docker-compose restart
```

### 场景 2：目标 VPS 需完全重置

```bash
cd /root/audiobook

# 停止并删除所有容器和数据卷
docker-compose down -v

# 重新部署
bash scripts/deploy/git-server-deploy.sh
```

### 场景 3：回退到源 VPS

如果迁移后发现问题，需要回退到源 VPS 运行：

```bash
# 在源 VPS 上重新启动服务
cd /root/audiobook
docker-compose up -d
```

> 前提：源 VPS 的数据未被修改（迁移导出不会删除源 VPS 数据）。

---

## 8. 常见问题

### Q: 迁移后 Web 服务无法连接数据库？

**A**：检查 `.env` 中的 `POSTGRES_PASSWORD` 是否与源 VPS 一致。导入脚本会自动复制 `.env`，但如果目标 VPS 之前有残留的 PostgreSQL 数据卷，可能导致密码不匹配。

解决方法：
```bash
docker-compose down -v
docker-compose up -d --build
# 然后重新运行导入脚本
bash scripts/project_migration/project_import.sh migration_bundle_YYYYMMDD_HHMMSS.tar.gz --force
```

### Q: 迁移后 YouTube OAuth 失效？

**A**：OAuth `refresh_token` 存储在 `youtube_credentials` 表中，不依赖回调地址，迁移后应该可以正常刷新。

如果 Token 已过期且无法刷新：
1. 确认 `SECRET_KEY` 与源 VPS 一致（检查 `.env`）
2. 在 Google Cloud Console 更新重定向 URI
3. 在 Web 界面重新授权频道

### Q: 迁移后加密数据无法读取？

**A**：`SECRET_KEY` 用于加密 `channels.oauth_client_secret`。确保 `.env` 中的 `SECRET_KEY` 与源 VPS 完全一致：

```bash
# 对比源 VPS 和目标 VPS 的 SECRET_KEY
grep SECRET_KEY .env
```

如果不一致，说明 `.env` 未正确恢复。检查导入脚本的日志确认 `.env` 恢复步骤是否成功。

### Q: 音频输出文件没有迁移？

**A**：默认不迁移音频输出文件。如需迁移，在源 VPS 导出时使用 `--with-output` 参数：

```bash
bash scripts/project_migration/project_export.sh --with-output
```

> 注意：输出文件可能占用大量磁盘空间和传输带宽。

### Q: 迁移包太大，SCP 传输很慢/中断？

**A**：使用 `rsync` 替代 `scp`（支持断点续传）：

```bash
rsync -avP --partial /root/audiobook/backups/migration_bundle_*.tar.gz root@TARGET_VPS_IP:/root/audiobook/
```

### Q: 如何查看迁移包内容？

```bash
tar tzf migration_bundle_YYYYMMDD_HHMMSS.tar.gz
```

### Q: 目标 VPS 端口被占用？

```bash
# 检查端口占用
ss -tlnp | grep -E '59386|38080|5432'

# 如需修改端口，编辑 docker-compose.yml 中的 ports 映射
```

### Q: 目标 VPS 架构不同（ARM vs x86）？

DeepFilter 降噪二进制仅支持 `x86_64`。如果目标 VPS 是 ARM 架构（如 Ampere、Graviton），降噪功能将不可用，但其他功能正常。

### Q: 可以只迁移数据库不迁移配置吗？

可以。手动提取迁移包中的 `db_backup.sql.gz`，然后使用项目的 `db_restore.sh` 脚本恢复：

```bash
# 解包迁移包
tar xzf migration_bundle_YYYYMMDD_HHMMSS.tar.gz -C /tmp/migration

# 只恢复数据库
bash scripts/db_backup/db_restore.sh /tmp/migration/db_backup.sql.gz
```

> 但注意：如果不迁移 `.env`，`SECRET_KEY` 不一致会导致加密数据无法解密。

---

## 9. 脚本参数参考

### project_export.sh（源 VPS 运行）

| 参数 | 说明 |
|------|------|
| 无参数 | 导出到 `./backups/`，不含输出文件 |
| `<目录>` | 导出到指定目录 |
| `--with-output` | 包含音频输出文件 |

```bash
bash scripts/project_migration/project_export.sh                     # 默认
bash scripts/project_migration/project_export.sh /tmp                # 指定目录
bash scripts/project_migration/project_export.sh --with-output       # 含输出文件
bash scripts/project_migration/project_export.sh /tmp --with-output   # 指定目录 + 含输出文件
```

### project_import.sh（目标 VPS 运行）

| 参数 | 说明 |
|------|------|
| `<迁移包路径>` | 迁移包文件路径（必须） |
| `--force` | 跳过确认提示 |

```bash
bash scripts/project_migration/project_import.sh migration_bundle_20260721_120000.tar.gz
bash scripts/project_migration/project_import.sh migration_bundle_20260721_120000.tar.gz --force
```

---

## 10. 完整操作示例

```bash
# ═══ 源 VPS (VPS-A) ═══
cd /root/audiobook
bash scripts/project_migration/project_export.sh
# 输出: backups/migration_bundle_20260721_120000.tar.gz (15M)

# ═══ 传输 ═══
scp backups/migration_bundle_20260721_120000.tar.gz root@VPS-B_IP:/root/audiobook/

# ═══ 目标 VPS (VPS-B) ═══
cd /root/audiobook
git pull
bash scripts/project_migration/project_import.sh migration_bundle_20260721_120000.tar.gz
# 输入 yes 确认

# ═══ 迁移后配置 ═══
nano .env
# 修改 BASE_URL=http://VPS-B_IP:59386

# 更新 Google Cloud Console OAuth 重定向 URI
# https://console.cloud.google.com/apis/credentials

# 重启服务
docker-compose restart web

# ═══ 停止源 VPS ═══
# 在 VPS-A 上执行
cd /root/audiobook
docker-compose down
```
