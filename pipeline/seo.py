"""运行核心：SEO 文案生成（统一 AI 服务）。"""

from __future__ import annotations

import json
import os

from .runtime import log
from .cover import generate_seo_dict


def auto_create_youtube_seo(book_name, book_desc, output_path, token=None):
    """生成 SEO 文案并写入 JSON 文件。

    返回 (ok, seo_dict)。`token` 参数仅为兼容旧调用签名，已不再使用。
    """
    log.info("【📝 AI文案大师】[%s] 分析书籍内容以撰写 YouTube SEO 最优化简介...", book_name)

    try:
        seo_dict = generate_seo_dict(book_name, book_desc, attempt=1)
    except Exception as exc:  # noqa: BLE001
        log.error("❌ SEO 文案生成失败：%s", exc)
        return False, {}

    try:
        with open(output_path, "w", encoding="utf-8") as f:
            json.dump(seo_dict, f, ensure_ascii=False, indent=2)
    except Exception as exc:  # noqa: BLE001
        log.error("❌ SEO 文案写入文件失败：%s", exc)
        return False, {}

    log.info("🎉 YouTube SEO 结构化文案 (JSON) 已保存: %s", os.path.basename(output_path))
    return True, seo_dict
