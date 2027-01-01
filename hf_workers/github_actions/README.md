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
