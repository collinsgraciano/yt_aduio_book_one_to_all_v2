# HF 外包架构部署指南

## 架构概览

本系统采用 **「本机自跑 + HF 外包」双轨架构**，在保留原有本机 pipeline 直跑能力的基础上，将算力密集型任务外包至 Hugging Face (HF) 免费 Docker 空间。

```
┌─────────────────────────────────────────────────────────┐
│                    VPS（你的服务器）                       │
│                                                         │
│  ┌─────────────┐     ┌──────────────────────────────┐  │
│  │  Backend     │     │  VPS 中继调度器 (:38080)      │  │
│  │  (FastAPI)   │────▶│  · 任务调度                   │  │
│  │  轨道A：本机  │     │  · TG API 中继               │  │
│  │  自跑pipeline │     │  · YouTube OAuth 中继         │  │
│  └─────────────┘     │  · 配置/密钥分发              │  │
│         │             │  · 结果回调                   │  │
│         │             └──────────┬───────────────────┘  │
│         │                        │ HTTP                  │
│         │             ┌──────────▼───────────────────┐  │
│         │             │     PostgreSQL 数据库         │  │
│         │             │  (hf_jobs 队列 + 章节状态)     │  │
│         │             └──────────────────────────────┘  │
│         │                        │                      │
└─────────┼────────────────────────┼──────────────────────┘
          │ 轨道A                   │ 轨道B
          │ 本机直跑                 │ HF 外包
          ▼                        ▼
   ┌──────────────┐     ┌──────────────────────────┐
   │  本机 pipeline │     │  HF Space (免费 Docker)    │
   │  process_book()│     │  · 统一 Worker (×N)       │
   │  串行执行      │     │    流水线槽位 + 测试槽位   │
   └──────────────┘     │  复用 pipeline/ 全部逻辑   │
                        │  凭证不落地（经 VPS 中继）  │
                        └──────────────────────────┘
```

### 双轨对照

| 维度 | 轨道A（本机自跑） | 轨道B（HF 外包） |
|------|-------------------|------------------|
| 入口 | 频道详情页「仅TG缓存完整书处理+上传」按钮 | 频道详情页「HF外包：TG缓存完整书投递」按钮 |
| 执行位置 | VPS 本机 | HF Space 远程 Worker |
| 凭证 | 本机直接持有 | 经 VPS 中继代理，不落地 HF |
| 并发 | 串行（单 VPS） | 并行（多 HF Space） |
| API | `/api/tasks` | `/api/tasks-hf/seed` |
| 测试 | `/api/tests/*` | `/api/tests-hf/*` |

### 统一 Worker 设计

流水线 Worker 和测试 Worker 合并为**单个 HF Space**，通过双槽位组隔离资源：

| 槽位组 | 数量 | 用途 | 调度方式 |
|--------|------|------|----------|
| `PIPELINE_SLOTS` | 默认 1 | 重型流水线任务（TG下载→混音→AI→封装→上传） | 队列认领（异步） |
| `TEST_SLOTS` | 默认 1 | 轻量测试实验（AI/上传/TG下载/BGM混音） | 同步执行（前端直等） |

两组独立计数，互不阻塞：流水线任务运行时仍可接受测试请求。

---

## 组件清单

```
hf_workers/
├── vps_relay/            # VPS 中继调度器（已合并到主 docker-compose.yml，随主项目一起部署）
│   ├── app.py            # Flask 应用：调度 + 中继 + 配置分发
│   ├── Dockerfile
│   └── requirements.txt
├── unified_worker/       # HF 统一 Worker（部署在 HF Space）
│   ├── app.py            # Flask 应用：双槽位管理 + 流水线/测试端点
│   ├── runner.py         # 测试执行器：AI/上传/TG下载/BGM混音
│   ├── Dockerfile        # 构建上下文为项目根目录
│   └── requirements.txt
└── README.md             # 本文件
```

---

## 部署步骤

### 第一步：VPS 中继调度器（随主项目一键部署）

VPS 中继调度器已合并到主项目 `docker-compose.yml`，无需单独部署。运行主项目部署脚本时自动一起构建启动：

```bash
cd /root/audiobook
bash scripts/deploy/git-server-deploy.sh
```

部署脚本会自动检测 `hf_workers/vps_relay/` 目录的源码变更，按需重建镜像。启动后三个容器同时运行：

| 容器 | 端口 | 说明 |
|------|------|------|
| `audiobook_postgres` | 5432 | PostgreSQL 数据库 |
| `audiobook_web` | 59386 | Web 管理系统 |
| `hf-vps-relay` | 38080 | HF 中继调度器 |

访问 `http://VPS_IP:38080` 可查看中继管理面板。
在面板「⚙️ 配置管理」中可实时修改所有配置（Worker URLs、调度参数、流水线参数等），保存后立即生效，无需重启。

> 中继调度器的数据库连接串由 `docker-compose.yml` 自动配置（使用容器名 `postgres:5432`），复用主项目 `.env` 中的 `POSTGRES_PASSWORD`，无需额外设置。
>
> 如需设置中继面板密码，在 `.env` 中添加 `RELAY_WEB_PASSWORD=your_password`。

### 第二步：部署 HF 统一 Worker

#### 2.1 在 Hugging Face 创建 Space

1. 登录 [huggingface.co](https://huggingface.co)
2. 点击右上角头像 → New Space
3. 设置：
   - **Owner**: 你的用户名
   - **Space name**: `audiobook-worker-1`（可创建多个实现并行）
   - **License**: MIT
   - **SDK**: Docker
   - **Visibility**: Public（免费版必须 Public）或 Private（付费）

#### 2.2 上传代码到 HF Space

HF Space 的 Docker 构建上下文是 Space 仓库根目录，但我们的 Dockerfile 需要项目根目录作为上下文（因为要 COPY pipeline/）。

```bash
# 1. 克隆 HF Space 仓库
git clone https://huggingface.co/spaces/你的用户名/audiobook-worker-1
cd audiobook-worker-1

# 2. 复制文件
cp /path/to/project/hf_workers/unified_worker/Dockerfile .
cp /path/to/project/hf_workers/unified_worker/app.py .
cp /path/to/project/hf_workers/unified_worker/runner.py .
cp /path/to/project/hf_workers/unified_worker/requirements.txt .
cp /path/to/project/hf_workers/shared.py .
cp -r /path/to/project/pipeline/ ./pipeline/

# 3. 修改 Dockerfile 中的 COPY 路径
#    将 COPY hf_workers/unified_worker/requirements.txt 改为 COPY requirements.txt
#    将 COPY hf_workers/unified_worker/app.py 改为 COPY app.py
#    将 COPY hf_workers/unified_worker/runner.py 改为 COPY runner.py
#    将 COPY hf_workers/unified_worker/shared.py 改为 COPY shared.py
#    将 COPY pipeline/ 保持不变

# 4. 在 HF Space 的 Settings → Repository secrets 中添加环境变量：
#    - POSTGRES_DSN: postgresql://audiobook_app:你的数据库密码@你的VPS公网IP:5432/audiobook
#    - VPS_RELAY_URL: http://你的VPS公网IP:38080

# 5. 提交推送
git add .
git commit -m "Initial unified worker"
git push
```

> **注意**：HF Space 的 `POSTGRES_DSN` 中需要使用 VPS **公网 IP**（不是 Docker 内部地址），因为 HF Space 在远程运行。

#### 2.3 验证统一 Worker

```bash
# 等待 HF Space 构建完成（约 5-10 分钟），然后：
curl https://你的用户名-audiobook-worker-1.hf.space/health
# 应返回: {"ok": true, "worker_id": "hf_xxxx", "free_slots": 1, "test_free_slots": 1, ...}
```

### 第三步：配置 VPS 中继的 Worker 地址

将 HF Space 的地址填入 VPS 中继调度器（三选一）：

**方法一：通过中继管理面板（推荐）**

1. 浏览器访问 `http://VPS_IP:38080`
2. 进入「⚙️ 配置管理」
3. 在 `worker_urls` 中填入 HF Space 地址
4. 保存，立即生效，无需重启

**方法二：通过 API**

```bash
curl -X POST http://VPS_IP:38080/api/config \
  -H "Content-Type: application/json" \
  -d '{"worker_urls": ["https://你的用户名-audiobook-worker-1.hf.space"]}'
```

**方法三：编辑 .env 后重新部署**

在项目根目录 `.env` 中设置：
```bash
WORKER_URLS=https://你的用户名-audiobook-worker-1.hf.space
```
然后运行 `bash scripts/deploy/git-server-deploy.sh` 重启。

### 第四步：在后端全局设置中配置

登录本机后端管理系统 → 全局设置 → 找到 **🛰️ HF 外包** 分类：

| 配置项 | 说明 | 示例值 |
|--------|------|--------|
| `VPS_RELAY_URL` | VPS 中继调度器地址 | `http://VPS_IP:38080` |
| `HF_TEST_WORKER_URLS` | HF 测试 Worker 地址（逗号分隔，与统一 Worker 相同） | `https://你的用户名-audiobook-worker-1.hf.space` |

> **注意**：`HF_TEST_WORKER_URLS` 与 VPS 中继的 `WORKER_URLS` 指向同一个 HF Space，只是后端转发层和 VPS 中继各自独立读取配置。

保存后即可在前端使用 HF 外包功能。

---

## 使用指南

### 流水线外包（轨道B）

1. **投递任务**：进入「频道管理」→ 选择频道 → 点击「HF外包：TG缓存完整书投递」
   - 系统自动筛选所有章节均已上传 TG 的完整书
   - 写入 `hf_jobs` 队列，状态为 `pending`

2. **自动调度**：VPS 中继调度器后台运行，自动将 `pending` 任务派发给空闲 HF Worker
   - 调度间隔默认 15 秒
   - Worker 超时默认 1440 分钟（24 小时）

3. **查看进度**：点击侧栏「HF外包任务」查看任务队列
   - 统计卡片：待处理 / 处理中 / 已完成 / 失败
   - 任务列表：点击行查看详情（结果、错误信息）
   - 调度器控制：启动 / 停止 / 重置卡住任务

4. **Worker 执行流程**：
   ```
   认领任务(atomic) → 拉取配置(VPS中继) → TG下载(VPS中继代理) 
   → BGM混音 → AI封面 → SEO文案 → MP4封装 
   → YouTube上传(VPS中继持Token) → 写回结果 → 回调VPS
   ```

5. **结果展示**：任务完成后，结果（YouTube URL 等）写回 `hf_jobs` 表，
   前端「HF外包任务」页面和「有声书 YouTube 管理系统」均可查看。

### 测试实验外包

在任意测试页面（AI测试 / 上传测试 / TG音频下载 / BGM混音测试）中：

1. 打开「**使用 HF 外包执行（远程 Worker）**」开关
2. 正常填写测试参数并运行
3. 请求自动转发到 HF 统一 Worker 的测试槽位执行
4. 结果返回前端展示

> **注意**：HF Space 冷启动可能需要 30-60 秒，首次请求请耐心等待。

---

## 凭证安全架构

HF Worker **不持有任何敏感凭证**，所有 API 调用均通过 VPS 中继代理：

| 凭证 | 存储位置 | HF Worker 访问方式 |
|------|----------|-------------------|
| `TG_BOT_TOKEN` | VPS 环境变量 | `/tg-api/*` 代理转发 |
| YouTube refresh_token | VPS 数据库 | `/yt-api/<channel>/token` 分发短期 access_token |
| ModelScope Token | VPS 中继配置 | `/api/test-config` 动态分发 |
| PostgreSQL DSN | HF Space Secrets | Worker 直连（只用于读写任务状态） |

### TG API 中继流程

```
HF Worker → POST VPS:38080/tg-api/bot{token}/getFile
         → VPS 持 Token 调用 api.telegram.org
         → 返回结果给 HF Worker
         → HF Worker 下载文件（直连 TG CDN，无需 Token）
```

### YouTube 上传流程（token 分发模式）

HF Worker **不持有** refresh_token，但可以直接向 YouTube Data API 上传大文件。
VPS 只分发短期 access_token（1 小时有效），大文件不经 VPS 中转。

```
HF Worker → GET VPS:38080/yt-api/<channel>/token
         → VPS 用 refresh_token 刷新，返回 access_token + 排期决策
         → HF Worker 用 access_token 直连 YouTube Data API 上传 MP4
         → 上传完成后 HF Worker 调用 VPS /yt-api/<channel>/playlist-sync
         → VPS 持本地凭证同步播放列表（轻量元数据操作）
```

> **为什么不让 HF 直接持有 refresh_token？**
> refresh_token 是长期凭证（有效期数月），HF Space 是公开环境，泄露风险高。
> access_token 只有 1 小时有效期，即使泄露影响极小。VPS 在内网，安全可控。

---

## 环境变量参考

### VPS 中继调度器

> 以下变量由主项目 `docker-compose.yml` 自动配置（复用 `.env` 中的 `POSTGRES_PASSWORD`），通常无需手动修改。
> `WORKER_URLS` 和 `RELAY_WEB_PASSWORD` 可在 `.env` 中设置，也可通过管理面板实时修改。

| 变量 | 必填 | 默认值 | 说明 |
|------|------|--------|------|
| `POSTGRES_DSN` | ✅ | 自动配置 | PostgreSQL 连接串（容器内 `postgres:5432`） |
| `WORKER_URLS` | ✅ | - | HF 统一 Worker 地址（逗号分隔，可在面板修改） |
| `AI_API_BASE_URL` / `AI_API_KEY` 等 | - | 自动配置 | 由主项目 `global_settings` 的 `AI_*` 配置经 `/api/test-config` 下发，无需在此单独设置 |
| `WEB_PORT` | - | 38080 | 管理面板端口 |
| `WEB_PASSWORD` | - | - | 管理面板密码（空=无密码，可在面板修改） |
| `CHECK_INTERVAL` | - | 15 | 调度器检查间隔（秒，可在面板修改） |
| `STUCK_TIMEOUT_M` | - | 1440 | Worker 超时阈值（分钟，可在面板修改） |
| `CLEANUP_INTERVAL` | - | 600 | 清理间隔（秒，可在面板修改） |
| `AUTO_START_SCHEDULER` | - | 1 | 启动时自动开启调度器 |
| `RELAY_CONFIG_FILE` | - | /data/relay_config.json | 面板配置持久化路径 |

> **提示**：除 `POSTGRES_DSN`、`WEB_PORT`、`AUTO_START_SCHEDULER` 外，其余配置均可在 Web 面板「⚙️ 配置管理」中实时修改并持久化保存，无需重启容器。面板还支持流水线参数覆盖（DeepFilter、TG 下载、YouTube 排期等），修改后分发给 HF Worker 生效。

### HF 统一 Worker

| 变量 | 必填 | 说明 |
|------|------|------|
| `POSTGRES_DSN` | ✅ | PostgreSQL 连接串（HF Space Secrets） |
| `VPS_RELAY_URL` | ✅ | VPS 中继地址（如 `http://VPS_IP:38080`） |
| `PORT` | - | 监听端口（HF 默认 7860） |
| `PIPELINE_SLOTS` | - | 流水线并发槽位数（默认 1） |
| `TEST_SLOTS` | - | 测试并发槽位数（默认 1） |
| `OUTPUT_ROOT` | - | 输出目录（默认 `/tmp/output`） |
| `MUSIC_DIR` | - | BGM 音乐目录（默认 `/data/music`，启动时自动从 HF Datasets 下载） |
| `MUSIC_ZIP_URL` | - | BGM 音乐 zip 包地址（默认 HF Datasets 上的 `Parisian Breeze.zip`） |

---

## API 端点参考

### 后端转发层（本机 Backend）

| 端点 | 方法 | 说明 |
|------|------|------|
| `/api/tasks-hf/seed` | POST | 投递 TG 缓存完整书到 HF 队列 |
| `/api/tasks-hf/seed-direct` | POST | 直接写入 hf_jobs（不经 VPS 中继） |
| `/api/tasks-hf/status` | GET | 查询 HF 任务全局状态 |
| `/api/tasks-hf/jobs` | GET | 分页查询 HF 任务列表 |
| `/api/tasks-hf/jobs/{id}` | GET | 查询单个 HF 任务详情 |
| `/api/tasks-hf/scheduler/start` | POST | 启动 VPS 调度器 |
| `/api/tasks-hf/scheduler/stop` | POST | 停止 VPS 调度器 |
| `/api/tasks-hf/reset-stuck` | POST | 重置卡住的任务 |
| `/api/tasks-hf/relay-status` | GET | 查询 VPS 中继状态 |
| `/api/tests-hf/ai` | POST | 转发 AI 测试到 HF Worker |
| `/api/tests-hf/upload` | POST | 转发上传测试到 HF Worker |
| `/api/tests-hf/tg-download` | POST | 转发 TG 下载测试到 HF Worker |
| `/api/tests-hf/bgm/download` | POST | 转发 BGM 音频下载到 HF Worker |
| `/api/tests-hf/bgm/mix` | POST | 转发 BGM 混音到 HF Worker |
| `/api/tests-hf/workers` | GET | 查询所有测试 Worker 健康状态 |

### VPS 中继调度器

| 端点 | 方法 | 说明 |
|------|------|------|
| `/api/status` | GET | 全局状态（调度器、Worker、队列） |
| `/api/seed-jobs` | POST | 筛选 TG 缓存完整书并入队 |
| `/api/scheduler/start` | POST | 启动调度器 |
| `/api/scheduler/stop` | POST | 停止调度器 |
| `/api/reset-stuck` | POST | 重置卡住的任务 |
| `/api/pipeline-config` | GET | 分发 pipeline 配置给 Worker |
| `/api/test-config` | GET | 分发测试配置给 Worker |
| `/api/callback` | POST | 接收 Worker 完成回调 |
| `/tg-api/<path>` | ANY | TG API 中继代理 |
| `/yt-api/<channel>/token` | GET | 分发 access_token + 排期决策 |
| `/yt-api/<channel>/info` | GET | 频道信息（上传测试用） |
| `/yt-api/<channel>/playlist-sync` | POST | 播放列表同步（VPS 代行） |

### HF 统一 Worker

| 端点 | 方法 | 说明 |
|------|------|------|
| `/health` | GET | 健康检查（返回流水线+测试槽位状态） |
| `/status` | GET | 详细状态 |
| `/process` | POST | 触发认领并处理流水线任务（VPS 调度器调用） |
| `/process-batch` | POST | 启动批量处理（连续认领多个流水线任务） |
| `/batch-status` | GET | 批量处理进度 |
| `/batch-stop` | POST | 停止批量处理 |
| `/run-sync` | POST | 同步执行测试（后端转发层调用） |
| `/refresh-config` | POST | 从 VPS 拉取最新配置 |
| `/test-relay` | GET | 测试 VPS 中继连通性 |
| `/sync-bgm` | POST | 手动触发 BGM 音乐下载 |
| `/bgm-status` | GET | 查询 BGM 下载状态 + 本地音乐文件数 |

---

## 故障排查

### HF Worker 冷启动超时

HF 免费 Space 会在闲置后休眠，首次请求可能需要 30-60 秒唤醒。

**解决方案**：
- 前端已显示「冷启动可能需 30-60 秒」提示
- 可通过 VPS 中继管理面板手动触发 Worker 唤醒
- 升级 HF Pro 账号可减少休眠频率

### TG API 限流

HF Worker 通过 VPS 中继访问 TG API，如果多个 Worker 并发可能触发限流。

**解决方案**：
- 配置多个 TG Bot Token（逗号分隔），系统自动轮换
- 设置 `TG_SERIAL_DOWNLOAD=true` 串行下载
- 设置 `TG_DOWNLOAD_INTERVAL_SECONDS=5` 降低请求频率

### Worker 卡住（processing 状态不更新）

如果 Worker 崩溃或网络中断，任务可能卡在 `processing` 状态。

**解决方案**：
1. 在「HF外包任务」页面点击「重置卡住的任务」
2. 或调用 API：`POST /api/tasks-hf/reset-stuck`
3. VPS 中继会自动将超时任务（默认 24 小时）重置为 `pending`

### BGM 音乐池自动下载

HF Space 的 `/data/music` 目录在重启后可能丢失。统一 Worker 启动时自动检测本地音乐池：
若已有音频文件则跳过，否则从 HF Datasets 下载 `Parisian Breeze.zip` 并解压：

```
HF Worker 启动 → 检查 /data/music 是否已有音频文件
              → 若为空 → 从 MUSIC_ZIP_URL 下载 zip 包
              → 解压到 /data/music → 清理临时文件
              → 若已有文件 → 跳过下载
```

也可通过 Worker 面板手动触发「同步BGM音乐」按钮，或调用 `POST /sync-bgm` API。

> BGM 音乐包地址可通过环境变量 `MUSIC_ZIP_URL` 自定义，默认指向 Hugging Face Datasets。

### Docker 构建失败（DeepFilter 下载）

统一 Worker 的 Dockerfile 会下载 DeepFilter 二进制，网络不稳定可能失败。

**解决方案**：
- Dockerfile 已加 `|| echo` 容错，TG 缓存模式不受影响
- 如需 DeepFilter，可手动下载后放入 HF Space

---

## 扩展：创建多个 Worker 实现并行

HF 免费 Space 每个实例资源有限，可通过创建多个 Space 实现并行处理：

1. 复制现有 Space（Settings → Duplicate this Space）
2. 命名 `audiobook-worker-2`、`audiobook-worker-3` 等
3. 在 VPS 中继配置中添加所有 Worker 地址（逗号分隔）
4. VPS 调度器自动分配任务给空闲 Worker

```
WORKER_URLS=https://user-audiobook-worker-1.hf.space,https://user-audiobook-worker-2.hf.space
```
