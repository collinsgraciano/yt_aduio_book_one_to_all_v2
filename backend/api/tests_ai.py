import base64
import io
import json
import os
import tempfile
import time
import traceback

from ._test_shared import (
    router, logger, _acquire_pipeline_lock, _build_test_config,
    _release_pipeline_lock, _capture_logs, _logs_text,
    AiTestRequest, UploadTestRequest, TgDownloadTestRequest,
    BgmDownloadRequest, BgmMixRequest,
)


@router.post("/ai")
def test_ai(body: AiTestRequest):
    """测试 AI 生成（SEO 文案 / 封面图片）。

    统一走 pipeline.ai_client 的新 AI 服务（文本 + 生图），
    返回生成结果、错误信息和运行日志。
    """
    ok, err = _acquire_pipeline_lock()
    if not ok:
        return {"success": False, "error": err, "logs": ""}

    cap = None
    try:
        from pipeline.config import apply_runtime_config
        config = _build_test_config()
        apply_runtime_config(config)

        with _capture_logs() as cap:
            print(f"[测试] AI 生成测试开始（类型: {body.test_type}，书名: {body.book_name}）", flush=True)
            results = {}
            errors = []

            # ── SEO 文案测试 ──
            if body.test_type in ("seo", "both"):
                print("[测试] → 开始 SEO 文案测试...", flush=True)
                try:
                    from pipeline.cover import generate_seo_dict

                    seo_dict = generate_seo_dict(body.book_name, body.book_desc, attempt=1)
                    if seo_dict and seo_dict.get("title"):
                        print("[测试] ✓ SEO 文案生成成功", flush=True)
                        results["seo"] = {"success": True, "content": seo_dict}
                    else:
                        err_summary = "SEO 文案为空或缺少 title"
                        print(f"[测试] ✗ SEO 文案生成失败: {err_summary}", flush=True)
                        results["seo"] = {"success": False, "error": err_summary}
                        errors.append(f"SEO: {err_summary}")
                except Exception as e:
                    tb = traceback.format_exc()
                    results["seo"] = {
                        "success": False,
                        "error": f"{type(e).__name__}: {e}",
                        "traceback": tb,
                    }
                    errors.append(f"SEO 异常: {type(e).__name__}: {e}")

            # ── 封面图片测试 ──
            if body.test_type in ("cover", "both"):
                print("[测试] → 开始封面图片测试...", flush=True)
                try:
                    from pipeline.cover import (
                        _dispatch_cover_text,
                        _dispatch_cover_image,
                    )

                    print("[测试] → 生成绘图提示词...", flush=True)
                    draw_prompt, prompt_errors = _dispatch_cover_text(
                        book_name=body.book_name,
                        book_desc=body.book_desc,
                        prompt_generation_attempt=1,
                    )
                    if not draw_prompt:
                        print("[测试] ✗ 绘图提示词生成失败", flush=True)
                        err_summary = (
                            " | ".join(prompt_errors[-5:])
                            if prompt_errors
                            else "提示词生成失败"
                        )
                        results["cover"] = {"success": False, "error": err_summary}
                        errors.append(f"封面提示词: {err_summary}")
                    else:
                        print(f"[测试] ✓ 提示词生成成功，开始生成图片（{body.resolution}）...", flush=True)
                        results["cover"] = {"draw_prompt": draw_prompt}

                        cover_path = os.path.join(
                            tempfile.gettempdir(),
                            f"test_cover_{int(time.time())}.jpg",
                        )
                        image_ok, image_errors = _dispatch_cover_image(
                            output_path=cover_path,
                            draw_prompt=draw_prompt,
                            resolution=body.resolution,
                        )
                        if image_ok and os.path.exists(cover_path):
                            size = os.path.getsize(cover_path)
                            print(f"[测试] ✓ 封面图片生成成功（{size // 1024} KB）", flush=True)
                            preview = ""
                            try:
                                from PIL import Image

                                with Image.open(cover_path) as img:
                                    img.thumbnail((400, 400))
                                    buf = io.BytesIO()
                                    img.convert("RGB").save(
                                        buf, format="JPEG", quality=70
                                    )
                                    preview = (
                                        "data:image/jpeg;base64,"
                                        + base64.b64encode(buf.getvalue()).decode()
                                    )
                            except Exception:
                                pass
                            results["cover"].update({
                                "success": True,
                                "file": cover_path,
                                "size": size,
                                "preview": preview,
                            })
                        else:
                            err_summary = (
                                " | ".join(image_errors[-5:])
                                if image_errors
                                else "图片生成失败"
                            )
                            print(f"[测试] ✗ 封面图片生成失败: {err_summary}", flush=True)
                            results["cover"].update({
                                "success": False,
                                "error": err_summary,
                            })
                            errors.append(f"封面图片: {err_summary}")
                except Exception as e:
                    tb = traceback.format_exc()
                    results["cover"] = {
                        "success": False,
                        "error": f"{type(e).__name__}: {e}",
                        "traceback": tb,
                    }
                    errors.append(f"封面异常: {type(e).__name__}: {e}")

            print(f"[测试] AI 测试完成，共 {len(errors)} 个错误", flush=True)

        return {
            "success": len(errors) == 0,
            "results": results,
            "logs": _logs_text(cap),
            "errors": errors,
            "config_used": {
                "AI_API_BASE_URL": config.get("AI_API_BASE_URL", ""),
                "AI_API_KEY": "***已配置***" if config.get("AI_API_KEY") else "未配置",
                "AI_TEXT_MODEL": config.get("AI_TEXT_MODEL", ""),
                "AI_TEXT_MODEL_FALLBACK": config.get("AI_TEXT_MODEL_FALLBACK", ""),
                "AI_IMAGE_MODEL": config.get("AI_IMAGE_MODEL", ""),
                "AI_MAX_RETRIES": config.get("AI_MAX_RETRIES", ""),
                "ENABLE_COVER_GENERATION": config.get("ENABLE_COVER_GENERATION"),
                "ENABLE_SEO_GENERATION": config.get("ENABLE_SEO_GENERATION"),
            },
        }
    except ImportError as e:
        return {
            "success": False,
            "error": f"Pipeline 模块导入失败（依赖可能未安装）: {e}",
            "logs": _logs_text(cap),
        }
    except Exception as e:
        tb = traceback.format_exc()
        return {
            "success": False,
            "error": f"{type(e).__name__}: {e}",
            "traceback": tb,
            "logs": _logs_text(cap),
        }
    finally:
        _release_pipeline_lock()
