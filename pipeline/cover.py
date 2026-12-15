"""运行核心：AI 封面生成 / 封面提示词 / SEO 文案（统一走 ai_client）。

本模块只负责：
- 组装提示词并调用 ai_client 的文本/图片统一接口
- 输出封面 JPEG 到指定路径、写出 SEO JSON
- 保留少量被其它模块引用的纯工具函数（_is_nonempty_local_file、_map_resolution_to_2k_size 等）
"""

from __future__ import annotations

import os

from . import ai_client as ai
from . import config as cfg
from .runtime import log
from .ai_client import (
    AIClientError,
    AIImagePolicyRejectedError,
    strip_markdown_code_fences as _strip_markdown_code_fences,
)


class CoverGenerationPolicyRejectedError(ai.AIImagePolicyRejectedError):
    """兼容保留：AI 生图请求命中提供商内容审核拒绝。"""


# ============================================================================
# 提示词模板
# ============================================================================

COVER_DRAW_SYSTEM_PROMPT = """角色设定：你是一位顶级 YouTube 封面设计师和 AI 绘图提示词专家。
你的任务是根据我提供的书名和简介，输出一段可直接用于高质量文生图模型的英文提示词。

设计原则：
1. 主体必须直接体现书的内容和情绪，适合 YouTube thumbnail 的高点击构图。
2. 书名对应的中文大字必须作为画面的核心视觉元素，要求醒目、可读、对比强烈。
3. 允许补充一个极短的中文副标题增强点击欲。
4. 输出必须强调高对比、高饱和、戏剧光影、电影感和 16:9 横版构图。

最后约束：
1. 只输出一段英文 prompt，不要输出解释、分析、列表或前缀。
2. 必须包含 --ar 16:9。
3. 画面风格要偏 YouTube thumbnail，而不是普通海报。"""

SEO_SYSTEM_PROMPT = """角色设定：
你现在是一位千万粉丝级别的 YouTube 运营专员与 SEO 大师。
你的任务是根据提供的【书名】和【内容简介】，为有声书视频精心打造一套高点击率（CTR）视频标题、引人入胜的描述、以及利于算法推荐的 #标签。

输出格式约束（必须严格遵守的铁律）：
你必须且只能返回一个合法的 JSON 格式对象字符串，绝对禁止输出任何多余的汉字解释、前言或者 Markdown 代码块标识！
JSON 必须严格有且只有以下三个 key：
{
  "title": "你设计的高吸引力长标题",
  "Description": "用Emoji点缀的带悬念和痛点的高转换率介绍词，长度大约 200 字。",
  "label": "#有声书 #个人成长 #认知刷新 等至少20个长短尾热门标签组"
}"""

COMBINED_SYSTEM_PROMPT = """你同时是顶级 YouTube 封面设计师和 SEO 大师。根据书名和简介，返回 JSON：
{
  "draw_prompt": "可直接用于文生图模型的英文提示词，60-120词，必须包含 --ar 16:9，强调高对比、高饱和、戏剧光影、电影感、16:9横版构图，书名中文大字作为核心视觉元素",
  "title": "高吸引力长标题",
  "Description": "用Emoji点缀的带悬念和痛点的高转换率介绍词，约200字",
  "label": "#有声书 #个人成长 #认知刷新 等至少20个长短尾热门标签"
}
只返回 JSON，不要其他文字、解释或 Markdown 标记。"""


# ============================================================================
# 纯工具函数
# ============================================================================

_2K_IMAGE_SIZES = {
    "2:3": (1664, 2496),
    "3:2": (2496, 1664),
    "3:4": (1760, 2368),
    "4:3": (2368, 1760),
    "4:5": (1824, 2272),
    "5:4": (2272, 1824),
    "1:1": (2048, 2048),
    "16:9": (2752, 1536),
    "9:16": (1536, 2752),
    "21:9": (3072, 1376),
    "9:21": (1344, 3136),
}


def _is_nonempty_local_file(path):
    return bool(path and os.path.exists(path) and os.path.getsize(path) > 0)


def _map_resolution_to_2k_size(resolution="1080p"):
    """将标准分辨率映射到最接近的 2K 尺寸（宽x高）"""
    res_to_ratio = {"720p": "4:3", "1080p": "16:9", "1440p": "16:9", "4k": "16:9"}
    ratio = res_to_ratio.get(str(resolution).lower(), "16:9")
    return _2K_IMAGE_SIZES.get(ratio, (2752, 1536))


def _image_size_for_resolution(resolution="1080p"):
    res_to_size = {"720p": "1280x720", "1080p": "1920x1080", "1440p": "2560x1440", "4k": "3840x2160"}
    return res_to_size.get(str(resolution).lower(), "1920x1080")


def _book_user_prompt(book_name, book_desc):
    return f"书名：[{book_name}]\n简介：[{book_desc}]"


# ============================================================================
# 文本生成（统一走 ai_client.ai_generate_text）
# ============================================================================

def generate_cover_draw_prompt(book_name, book_desc, attempt=1):
    """生成封面绘图提示词。失败抛出 AIClientError。"""
    draw_prompt = ai.ai_generate_text(
        COVER_DRAW_SYSTEM_PROMPT,
        _book_user_prompt(book_name, book_desc),
        purpose="封面提示词",
    )
    draw_prompt = str(draw_prompt or "").strip()
    if not draw_prompt:
        raise AIClientError("封面提示词接口未返回有效文本内容。")
    log.info("🎨 第 %d 次绘画请求 | 文本模型=%s\n%s", attempt, ai.get_ai_text_model(), draw_prompt)
    return draw_prompt


def generate_seo_dict(book_name, book_desc, attempt=1):
    """生成 SEO 结构化文案（title / Description / label）。失败抛出 AIClientError。"""
    raw_text = ai.ai_generate_text(
        SEO_SYSTEM_PROMPT,
        _book_user_prompt(book_name, book_desc),
        purpose="SEO 文案",
    )
    parsed = ai.parse_json_object(raw_text)
    title = str(parsed.get("title") or parsed.get("Title") or "").strip()
    description = str(parsed.get("Description") or parsed.get("description") or "").strip()
    label = parsed.get("label") or parsed.get("Label") or parsed.get("tags") or ""
    if isinstance(label, list):
        label = " ".join(str(item) for item in label if str(item).strip())
    label = str(label).strip()
    if not title:
        raise AIClientError("SEO 文案缺少 title 字段。")
    log.info("🎉 YouTube SEO 结构化文案已于第 %d 次生成成功。", attempt)
    return {"title": title, "Description": description, "label": label}


def generate_combined_text(book_name, book_desc, attempt=1):
    """单次调用同时生成封面绘图提示词 + SEO 文案。失败抛出 AIClientError。"""
    raw_text = ai.ai_generate_text(
        COMBINED_SYSTEM_PROMPT,
        _book_user_prompt(book_name, book_desc),
        purpose="合并文本(封面提示词+SEO)",
    )
    parsed = ai.parse_json_object(raw_text)
    draw_prompt = str(parsed.get("draw_prompt") or "").strip()
    seo_dict = {
        "title": str(parsed.get("title") or "").strip(),
        "Description": str(parsed.get("Description") or parsed.get("description") or "").strip(),
        "label": parsed.get("label") or "",
    }
    if isinstance(seo_dict["label"], list):
        seo_dict["label"] = " ".join(str(item) for item in seo_dict["label"] if str(item).strip())
    else:
        seo_dict["label"] = str(seo_dict["label"] or "").strip()
    if not draw_prompt or not seo_dict["title"]:
        raise AIClientError("合并文本缺少 draw_prompt 或 title。")
    log.info("✅ 合并文本生成成功（封面提示词 + SEO）。")
    return draw_prompt, seo_dict


# ============================================================================
# 调度封装（保持旧调用签名兼容，内部全部走统一 AI 服务）
# ============================================================================

def _dispatch_cover_text(book_name, book_desc, text_token_pool=None, prompt_generation_attempt=1):
    """生成封面绘图提示词，返回 (draw_prompt, errors)。"""
    try:
        return generate_cover_draw_prompt(book_name, book_desc, prompt_generation_attempt), []
    except Exception as exc:  # noqa: BLE001
        log.warning("⚠️ 封面提示词生成失败: %s", exc)
        return "", [str(exc)]


def _dispatch_seo_text(book_name, book_desc, text_token_pool=None, attempt=1, runner=None):
    """生成 SEO 文案，返回 (seo_dict, errors)。"""
    try:
        return generate_seo_dict(book_name, book_desc, attempt), []
    except Exception as exc:  # noqa: BLE001
        log.warning("⚠️ SEO 文案生成失败: %s", exc)
        return None, [str(exc)]


def _dispatch_combined_text(book_name, book_desc, text_token_pool=None, attempt=1):
    """一次生成封面提示词 + SEO 文案，返回 (draw_prompt, seo_dict, errors)。"""
    try:
        draw_prompt, seo_dict = generate_combined_text(book_name, book_desc, attempt)
        return draw_prompt, seo_dict, []
    except Exception as exc:  # noqa: BLE001
        log.warning("⚠️ 合并文本生成失败: %s", exc)
        return "", None, [str(exc)]


def _dispatch_cover_image(output_path, draw_prompt, resolution="1080p", image_token_pool=None):
    """生成封面图片，返回 (ok, errors)。

    命中内容审核拒绝时抛出 CoverGenerationPolicyRejectedError。
    """
    result = ai.ai_generate_image(prompt=draw_prompt, output_path=output_path)
    if result.get("success") and _is_nonempty_local_file(output_path):
        return True, []
    errors = result.get("errors") or [result.get("error") or "图片生成失败"]
    if result.get("policy_rejected"):
        raise CoverGenerationPolicyRejectedError(
            result.get("error") or "AI 生图命中提供商内容审核拒绝"
        )
    return False, errors


# ============================================================================
# 顶层封面生成入口
# ============================================================================

def auto_create_youtube_cover(book_name, book_desc, output_path, token=None, resolution="1080p"):
    """生成 YouTube 封面图（提示词 + 图片两步均走统一 AI 服务）。

    返回 True 表示成功，False 表示失败（错误会写入日志）。
    `token` 参数仅为兼容旧调用签名，已不再使用。
    """
    img_size = _image_size_for_resolution(resolution)
    log.info(
        "【🖼️ AI绘图】[%s] 分析有声书意境并生成 YouTube 封面 (%s)，模型=%s ...",
        book_name,
        img_size,
        ai.get_ai_image_model(),
    )

    try:
        draw_prompt = generate_cover_draw_prompt(book_name, book_desc, attempt=1)
    except Exception as exc:  # noqa: BLE001
        log.error("❌ AI 封面提示词生成失败：%s", exc)
        return False

    try:
        ok, errors = _dispatch_cover_image(output_path, draw_prompt, resolution)
        if ok:
            return True
        log.error("❌ AI 封面图片生成失败：%s", " | ".join(errors[-3:]))
        return False
    except AIImagePolicyRejectedError as exc:
        log.error("❌ AI 封面图片生成命中内容审核拒绝：%s", exc)
        return False
    except Exception as exc:  # noqa: BLE001
        log.error("❌ AI 封面图片生成异常：%s", exc)
        return False
