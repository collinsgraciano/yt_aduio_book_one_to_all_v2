"""HF 音频缓存测试端点（三级取源·第一级）。

验证指定 book_id / chapter_id 的已降噪章节音频能否从 Hugging Face 数据集
（HF_AUDIO_REPO，默认 PeterllTaylor/tg-aduio）直接下载：
  1. HEAD 探测可访问性（是否在缓存中、HTTP 状态）
  2. 可选实际下载到临时目录，校验大小后自动清理
"""

from __future__ import annotations

import os
import tempfile
import time
import traceback

from ._test_shared import (
    router, logger, _acquire_pipeline_lock, _build_test_config,
    _release_pipeline_lock, _capture_logs, _logs_text,
)
from .test_models import HfAudioTestRequest


@router.post("/hf-audio")
def test_hf_audio(body: HfAudioTestRequest):
    """测试 HF 数据集音频缓存（直链探测 + 可选实际下载）。"""
    book_id = body.book_id.strip()
    chapter_id = body.chapter_id.strip()

    # 未指定样本时从数据库取一个已上传 TG 的章节作为样本
    if not book_id or not chapter_id:
        from ..database import fetch_one
        from psycopg import sql

        row = fetch_one(
            sql.SQL(
                """SELECT book_id, chapter_id, book_name, chapter_name
                   FROM public.audiobook_chapters
                   WHERE telegram_file_id IS NOT NULL
                     AND telegram_file_id != ''
                     AND upload_status = 'uploaded'
                   ORDER BY uploaded_at DESC NULLS LAST
                   LIMIT 1"""
            )
        )
        if row and row.get("book_id") and row.get("chapter_id"):
            return {
                "success": False,
                "need_sample": True,
                "error": "未输入 book_id / chapter_id，已从数据库取到一条样本，点击「取样本」后重试",
                "sample": {
                    "book_id": str(row["book_id"]),
                    "chapter_id": str(row["chapter_id"]),
                    "book_name": row.get("book_name", ""),
                    "chapter_name": row.get("chapter_name", ""),
                },
                "logs": "",
            }
        return {
            "success": False,
            "error": "未输入 book_id / chapter_id，且数据库中无可用样本",
            "logs": "",
        }

    ok, err = _acquire_pipeline_lock()
    if not ok:
        return {"success": False, "error": err, "logs": ""}

    save_path = None
    cap = None
    try:
        from pipeline.config import apply_runtime_config
        config = _build_test_config()
        apply_runtime_config(config)

        with _capture_logs() as cap:
            from pipeline.hf_audio import (
                _is_hf_cache_enabled,
                build_hf_audio_url,
                probe_hf_audio,
                download_audio_from_hf,
            )

            enabled = _is_hf_cache_enabled()
            print(f"[测试] HF 音频缓存测试开始：{book_id}/{chapter_id}", flush=True)
            print(f"[测试] ENABLE_HF_AUDIO_CACHE={config.get('ENABLE_HF_AUDIO_CACHE', '(默认)')}", flush=True)
            print(f"[测试] HF_AUDIO_REPO={config.get('HF_AUDIO_REPO', '(默认)')} @ {config.get('HF_AUDIO_REVISION', 'main')}", flush=True)
            print(f"[测试] HF_AUDIO_TOKEN={'已配置' if str(config.get('HF_AUDIO_TOKEN') or '').strip() else '未配置（匿名下载）'}", flush=True)
            if not enabled:
                print("[测试] ✗ HF 音频缓存未启用（ENABLE_HF_AUDIO_CACHE=false 或 HF_AUDIO_REPO 为空）", flush=True)
                return {
                    "success": False,
                    "error": "HF 音频缓存未启用（请检查「相关设置」中 ENABLE_HF_AUDIO_CACHE 与 HF_AUDIO_REPO）",
                    "logs": _logs_text(cap),
                }

            url = build_hf_audio_url(book_id, chapter_id)
            print(f"[测试] 直链: {url}", flush=True)

            probe = probe_hf_audio(book_id, chapter_id)
            print(
                f"[测试] HEAD 探测: HTTP {probe.get('status')}，{'存在' if probe.get('exists') else '不存在/不可访问'}"
                + (f"，大小 {probe['size']} 字节" if probe.get("size") else "")
                + (f"，{probe.get('error')}" if probe.get("error") else ""),
                flush=True,
            )

            result = {
                "success": bool(probe.get("exists")),
                "book_id": book_id,
                "chapter_id": chapter_id,
                "url": url,
                "enabled": enabled,
                "http_status": probe.get("status"),
                "exists": bool(probe.get("exists")),
                "hf_size": probe.get("size", 0),
                "logs": _logs_text(cap),
            }

            if not probe.get("exists"):
                result["error"] = (
                    probe.get("error")
                    or "HEAD 探测失败"
                ) + "；该章节将自动回退 TG 缓存 → 掌阅直链"
                print("[测试] ✗ HF 缓存未命中（正式流水线会回退 TG/直链）", flush=True)
                return result

            msg = f"✅ 该章节在 HF 数据集中可访问（HTTP {probe.get('status')}）"
            if probe.get("size"):
                msg += f"，文件大小 {probe['size'] / 1024 / 1024:.2f} MB"
            result["message"] = msg

            if body.do_download:
                save_path = os.path.join(tempfile.gettempdir(), f"hf_test_{int(time.time())}.mp3")
                print("[测试] → 开始实际下载文件...", flush=True)
                t0 = time.time()
                dl = download_audio_from_hf(book_id, chapter_id, save_path, max_retries=2)
                elapsed = round(time.time() - t0, 2)
                result["download"] = {
                    "success": bool(dl.get("ok")),
                    "file_size": dl.get("file_size", 0),
                    "error": dl.get("error", ""),
                    "elapsed_seconds": elapsed,
                    "cleaned": True,
                }
                if dl.get("ok"):
                    size_kb = dl.get("file_size", 0) // 1024
                    print(f"[测试] ✓ 下载成功，文件大小 {size_kb} KB，耗时 {elapsed}s（测试文件已自动清理）", flush=True)
                    result["message"] += f"\n📥 下载成功，文件大小 {size_kb} KB，耗时 {elapsed}s（测试文件已自动清理）"
                else:
                    print(f"[测试] ✗ 下载失败: {dl.get('error', '')}", flush=True)
                    result["success"] = False
                    result["message"] += f"\n❌ 下载失败: {dl.get('error', '')}"

            print("[测试] HF 音频缓存测试完成", flush=True)
            return result
    except ImportError as e:
        return {
            "success": False,
            "error": f"Pipeline 模块导入失败（依赖可能未安装）: {e}",
            "logs": _logs_text(cap),
        }
    except Exception as e:
        return {
            "success": False,
            "error": f"{type(e).__name__}: {e}",
            "traceback": traceback.format_exc(),
            "logs": _logs_text(cap),
        }
    finally:
        if save_path and os.path.exists(save_path):
            try:
                os.remove(save_path)
            except Exception:
                pass
        _release_pipeline_lock()
