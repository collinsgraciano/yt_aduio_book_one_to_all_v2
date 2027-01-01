# GitHub Actions Worker PoC

用 GitHub 托管 runner 充当「HF Space Worker」的替代执行器，验证把重计算外包到 GitHub Actions 的可行性。
当前为 **PoC 隔离模式**：只消费 `hf_jobs` 中 `job_type = 'tg_cache_pipeline_gh_poc'` 的任务，
现有 HF Worker / VPS 中继调度器只处理 `tg_cache_pipeline`，两边互不干扰。

## 组成

| 文件 | 作用 |
|---|---|
| `.github/workflows/gh-worker-poc.yml` | 手动/API 触发的工作流，安装 ffmpeg 等依赖后运行入口脚本 |
| `hf_workers/github_actions/poc_runner.py` | 认领 POC 任务 → 调用 `unified_worker/app.py` 的流水线执行函数 → 写回结果 |

## 复用与隔离

- **复用**：直接 import `hf_workers/unified_worker/app.py`，调用其中的
  `_pipeline_process_job_wrapper()`，执行链路与 HF Worker 完全一致
  （拉中继配置 → `process_book` → 写 `hf_jobs.result` → 回调中继 → 写 `PROJECT_FLAG`）。
- **隔离**：
  - 认领 SQL 只匹配 `job_type = 'tg_cache_pipeline_gh_poc'`，HF Worker 与中继的
    `_reset_stuck_jobs` 都只处理 `tg_cache_pipeline`。
  - 不占用中继 `worker_urls`，不注册 `/health`，不改调度器。
  - Worker ID 前缀 `gh_`，与 HF 的 `hf_*` 区分。
- **脱敏**：脚本对所有日志统一做脱敏（`socks5h://user:pass@` → `socks5h://user:***@`，
  以及 DB 密码 / `RELAY_API_KEY`），因为公开仓库的 Actions 日志是公开的。

## 必需的仓库 Secrets

在仓库 Settings → Secrets and variables → Actions 配置：

| Secret | 值 |
|---|---|
| `POSTGRES_DSN` | `postgresql://audiobook_app:...@202.93.4.34:5432/audiobook` |
| `VPS_RELAY_URL` | `http://202.93.4.34:38080` |
| `RELAY_API_KEY` | 与 `.env` / 中继 / HF 三方一致 |

## 触发方式

```bash
curl -X POST \
  -H "Authorization: Bearer <GitHub PAT/Token>" \
  -H "Accept: application/vnd.github+json" \
  https://api.github.com/repos/collinsgraciano/yt_aduio_book_one_to_all_v2/actions/workflows/gh-worker-poc.yml/dispatches \
  -d '{"ref":"main","inputs":{"job_id":"0","dry_run":"false"}}'
```

- `dry_run: true`：只做 DB / 中继配置 / pipeline 导入 / BGM 音乐池自检，不认领任务。
- `job_id: "0"`：自动认领 POC 队列最早 pending 任务；指定数字则只认领该 job。

## 创建一条 POC 测试任务

```sql
INSERT INTO public.hf_jobs (job_type, book_id, channel_name, status, params)
VALUES ('tg_cache_pipeline_gh_poc', '<book_id>', 'test_RandomFun', 'pending',
        '<从 channel_configs.config_json 复制的参数>'::jsonb)
RETURNING job_id;
```

测试完成后可删除该行；注意成功跑完会在 `books.status` 追加 `test_RandomFun` 标记，
并在 test_RandomFun 频道产生真实 YouTube 上传记录。

## PoC 阶段已知限制

1. **6 小时硬上限**：`timeout-minutes: 355`，脚本内部 watchdog 在 330 分钟时主动释放任务并回队；
   被 GitHub 强杀时，下一次运行启动时会自动把心跳超时（>15 分钟）的 POC 任务重新入队。
2. **无常驻地址**：中继无法 ``/health`` 探测或 ``/process`` 触发，现阶段靠手动/API 触发；
   后续整合时需在中继加 GitHub 调度分支（用 Actions API 查 `in_progress` run 数当槽位）。
3. **DeepFilter 前置**：`pipeline` 包 import 时会固定读取 `/data/output/.deepfilter`，Actions runner 上该目录
   默认不可写。`poc_runner.py` 会在认领任务前自动 `sudo` 建目录并下载 `deep-filter-0.5.6` 二进制到该路径。
4. **每次冷启动**：实测首次 dry-run 总耗时约 53 秒（含 checkout、apt、pip、BGM 包 163 MB 下载）；
   `/tmp/music` 已用 `actions/cache` 缓存，后续可更快。
5. **磁盘**：实测 `ubuntu-latest` 空闲 84 GB（文档标注 14 GB SSD 为最低规格），2 章解读类短书无压力。
6. **公开日志**：公开仓库的 Actions 日志任何人可见，已做脱敏，但整合前仍需审计一遍 pipeline 输出。
7. **续跑**：进程被杀会丢失本地中间文件，依赖 DB `book_processing_states` 续跑（会重做部分下载/降噪）。

## 实测结果（2027-01-01，test_RandomFun 频道）

| 项目 | 结果 |
|---|---|
| dry-run 工作流 run `53081045322` | 成功，全流程 53 秒（含 checkout / apt / pip / BGM 163 MB 下载） |
| 真实任务 job `#1426`（书籍 `30014030`《白夜行（解读）》，2 章） | **done**，认领→完成 **55 秒**；runner 全程 1 分 43 秒 |
| 产出 | 上传成功 `https://youtu.be/TGboRDuatfU`（定时公开 `2027-01-02T03:23:43Z`，31.12 MB，单分片） |
| 书状态 | `books.status = 彩窗书馆,test_RandomFun`（test 频道标记已写入） |
| 隔离性 | 线上 `tg_cache_pipeline` 队列无任何变化；POC 记录在独立 `job_type` 下 |
| 日志脱敏 | 成功运行日志全文扫描，无代理密码 / DB 密码 / RELAY_API_KEY 泄露 |
| 首次踩坑 | `pipeline` 包 import 时固定使用 `/data/output/.deepfilter`，Actions runner 默认不可写 → 已在脚本中自动 `sudo` 建目录并下载二进制解决 |

注：`hf_worker_stats` 中每次任务会记 2 次（Worker 侧 + 中继回调侧各 1 次），这是现有 HF Worker 同样存在的统计口径，与 Actions 无关。

---

## 混合模式（Hybrid，生产溢出轨道）

在保留 3 个 HF Space 常驻 Worker 的基础上，由 VPS 中继在「HF 槽位全部满载且排队超过阈值」时，自动向多个备用 GitHub 账号派发 Actions 任务扩容。

### 调度规则（中继实现）

- 配置项（中继面板 → 🐙 GitHub Actions 扩容）：
  - `gh_enabled`：总开关（默认关闭）。
  - `gh_backlog_threshold`：待处理任务数阈值（默认 6）。只有 `pending > 阈值` 且本轮 HF 没有空闲槽位时才考虑派发。
  - `gh_max_concurrent`：账号池全局最大并行 run 数（默认 4）。
  - `gh_poll_interval`：查询各账号活动 run 数的缓存间隔（默认 20 秒，10~300）。
- 本轮最多派发 `min(全局上限 - 现有运行数, pending - 阈值)` 个 run；每个账号不超过各自的 `max_concurrent`，按占用率 + 上次派发时间轮转。
- 派发失败的账号退避 300 秒并记录错误；成功派发后在 90 秒保护窗口内不会重复派发。
- Actions runner 用 `poc_runner.py` 自动认领生产队列 `tg_cache_pipeline` 任务（频道公平轮转，与 HF Worker 相同），`worker_id` 形如 `gh_<账号名>_<uuid>`。
- git 工作流 `.github/workflows/gh-worker.yml` 始终检出**上游主仓库 main 的代码**，但运行在备用账号自己的 fork 仓库里（占用该账号的 Actions 免费分钟、请求带该账号 token）。

### 新增备用 GitHub 账号的步骤

1. 用备用账号在 GitHub 上 **Fork** 主仓库 `collinsgraciano/yt_aduio_book_one_to_all_v2`（公开仓库 fork 免费且不需要主账号操作；fork 后确认 fork 的 Actions 已启用，且包含 `.github/workflows/gh-worker.yml`）。
2. 在该 fork 仓库的 `Settings → Secrets and variables → Actions` 中添加三个 Secret（与主仓库相同值）：
   `POSTGRES_DSN`、`VPS_RELAY_URL`、`RELAY_API_KEY`。
3. 为备用账号生成 PAT（细粒度：目标仓库为 fork 仓库，权限 Actions: Read and write、Contents: Read、Metadata: Read；或经典 PAT 勾选 `repo` + `workflow`）。
4. 打开中继面板 `http://202.93.4.34:38080`（密码见 VPS `.env` 的 `RELAY_WEB_PASSWORD`）→「🐙 GitHub Actions 扩容」→「+ 添加 GitHub 账号」：
   填写名称、owner（备用账号用户名）、repo（fork 仓库名）、workflow（`gh-worker.yml`）、ref（`main`）、Token、**该账号独立代理**（如 `socks5h://user:pass@ip:port`，留空=直连）、该账号最大并发数（建议 1~2）。
5. 点「测试」验证 Token/仓库/工作流联通性 → 启用该账号 → 打开「启用 GitHub 扩容」并保存扩容设置。
6. 随时可「停用 / 编辑 / 删除」账号；删除后中继立即停止向其派发。


### 自动写入 fork 的 Secrets（面板按钮「配置Secrets」）

中继面板账号行的「配置Secrets」按钮会调用 `POST /api/gh-accounts/<id>/setup-secrets`：
用该账号自己的 Token 取 fork 仓库公钥（libsodium sealed box 加密）→ 依次写入 `POSTGRES_DSN`、`VPS_RELAY_URL`、`RELAY_API_KEY` → 回读列表校验。

- Token 要求：fine-grained PAT 需 `Repository permissions → Secrets: Read and write`（GitHub 文档明确创建/更新仓库 Secret 需 Secrets write）。
- 写入值由中继自身环境推导：`POSTGRES_DSN` 取容器内 `POSTGRES_DSN` 并把主机 `postgres` 换成 `RELAY_PUBLIC_HOST`（默认 `202.93.4.34`）；`VPS_RELAY_URL` 取 `RELAY_PUBLIC_URL`（默认 `http://202.93.4.34:38080`）；`RELAY_API_KEY` 取 `get_relay_api_key()`。
- 接口返回值对 Secret 明文做脱敏（DSN 密码、RELAY_API_KEY 只留首尾字符）。
- `账号测试` 接口同时会列出 Secrets 缺失情况（Token 未开 Secrets 读取权限时显示为"无法检查"）。

### 新增账号的默认安全行为（Save 即配置 Secrets）

- **新建账号默认停用**（表单「保存后启用该账号」默认不勾选）；停用状态下不会被派发任务。
- **保存账号时自动写入 Secrets**：创建/更新接口默认带 `auto_secrets=true`，保存后立即执行 `_gh_setup_secrets_for()`
  （取公钥 → 加密写 `POSTGRES_DSN`/`VPS_RELAY_URL`/`RELAY_API_KEY` → 回读校验），结果随响应返回；
  若 Secrets 写入失败且同时请求了启用，账号会被**强制保持停用**并提示。
- **派发闸门**：账号记录带 `secrets_ready`（`true` 已确认齐全 / `false` 未就绪 / `null` 未检查）。
  `_gh_dispatch_for_backlog` 只会向 `secrets_ready is True` 的账号派发；`null` 时做一次只读探测（300 秒节流）
  并回写；探测确认缺失的账号被跳过并记告警日志，避免"没配 Secrets 就派发必然失败"。
- 账号行「测试」也会在可读时更新 `secrets_ready`；面板状态列显示 `Secrets ✓ / 未就绪 / 未确认`。
- 面板「启用/停用」切换只改 `enabled`（请求带 `auto_secrets=false`），不会触发 GitHub API 调用；
  对 `secrets_ready=false` 的账号点启用会二次确认。

### 安全说明

- 账号 token 与代理密码只保存在 VPS 持久卷 `relay_config.json`（容器内 `/data`）中；面板和接口返回一律脱敏（`ghp_***last4`、`socks5h://***@host:port`）。
- 公共仓库的 Actions 运行日志公开可见，`poc_runner.py` 已对代理凭据 / DB 密码 / `RELAY_API_KEY` 做日志脱敏。
- 备用账号的 fork 仓库同样必须使用**独立 Secrets**，不要把主账号的凭据目录放进公开仓库。
