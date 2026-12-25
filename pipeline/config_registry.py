"""配置键类型注册表 —— 后端、VPS 中继、Worker 共用同一份类型定义。

背景：配置默认值过去散落在 backend/config_schema.py、pipeline/config.py，
VPS 中继又手抄了一份 _bool_keys/_int_keys/_float_keys 用于把 global_settings /
channel_runtime_settings 的字符串值转换成正确类型。手抄集合一旦漏键，
布尔值会被当成非空字符串（"false" 在 Python 里为真），造成难以排查的行为异常。

本模块是唯一的类型权威：
  - backend/config_schema.py 的 type 必须与此处一致（tests/test_config_registry.py 会校验）
  - VPS 中继 pipeline_config() 用 coerce_config_value() 做类型转换
  - pipeline / Worker 直接复用同一转换逻辑

注意：本文件只依赖标准库，且不导入同包其它模块——
VPS 中继镜像会把本文件单独 COPY 到 /app 作为顶级模块导入。
"""

from __future__ import annotations

# ── bool 型配置键 ──
BOOL_KEYS: frozenset[str] = frozenset({
    "APPEND_TAGS_TO_DESC", "APPEND_TAGS_TO_TITLE", "CLEANUP_COMPLETED_SPLIT_STATES",
    "CLEANUP_INTERMEDIATE_FILES_AFTER_SUCCESS", "ENABLE_AUTO_INSTALL_OPENCC", "ENABLE_BGM_MIX",
    "ENABLE_COVER_GENERATION", "ENABLE_DEEPFILTER", "ENABLE_DYNAMIC_VOLUME",
    "ENABLE_SEO_GENERATION", "ENABLE_SPECTRAL_SHAPING", "ENABLE_TG_AUDIO_CACHE",
    "ENABLE_HF_AUDIO_CACHE", "ENABLE_VIDEO_GENERATION", "ENABLE_YOUTUBE_PODCAST_RUNTIME",
    "ENABLE_YOUTUBE_PODCAST_SPLIT_PLAYLIST", "ENABLE_YOUTUBE_PODCAST_UNIFIED_SHOW",
    "ENABLE_YOUTUBE_TRADITIONAL_LOCALIZATION", "ENABLE_YOUTUBE_UPLOAD", "FORCE_REPROCESS",
    "ONLY_TG_CACHED_BOOKS", "PRIORITIZE_INTERRUPTED_BOOKS", "QUIET_RUNTIME_OUTPUT",
    "SKIP_EXISTING", "TG_SERIAL_DOWNLOAD",
})

# ── int 型配置键 ──
INT_KEYS: frozenset[str] = frozenset({
    "AI_CONNECT_TIMEOUT", "AI_IMAGE_TIMEOUT", "AI_MAX_RETRIES", "AI_TEXT_TIMEOUT",
    "AUDIO_DOWNLOAD_CONNECT_TIMEOUT", "AUDIO_DOWNLOAD_MAX_RETRY_ATTEMPTS",
    "AUDIO_DOWNLOAD_MAX_TOTAL_SECONDS", "AUDIO_DOWNLOAD_READ_TIMEOUT",
    "AUDIO_DOWNLOAD_STUCK_LOG_INTERVAL_SECONDS", "AUDIO_BITRATE_KBPS", "BGM_BASE_GAIN_DB", "BGM_DUCK_ATTACK_MS",
    "BGM_DUCK_RATIO", "BGM_DUCK_RELEASE_MS", "BGM_DUCK_THRESHOLD_DB",
    "BGM_DUCK_THRESHOLD_OFFSET_DB", "BGM_INTRO_OUTRO_SECONDS", "DEEPFILTER_WORKERS",
    "DOWNLOAD_WORKERS", "FADE_DURATION_MS", "HF_AUDIO_TIMEOUT_SECONDS", "HIGHPASS_FREQ", "MAX_PROCESS_COUNT",
    "MAX_RETRIES", "MIN_BOOK_DURATION_SECONDS", "MIN_VOLUME_DB", "REQUEST_TIMEOUT",
    # 仅后端清理服务读取（global_settings 字符串），登记到注册表以与 schema 保持一致
    "STATE_CLEANUP_TTL_HOURS",
    "TG_DOWNLOAD_INTERVAL_SECONDS", "VIDEO_KEYFRAME_INTERVAL", "VIDEO_X264_CRF", "VOLUME_OFFSET_DB",
    "YOUTUBE_DAILY_PUBLISH_LIMIT",
    "YOUTUBE_PODCAST_IMAGE_MAX_BYTES", "YOUTUBE_PODCAST_IMAGE_SIZE",
    "YOUTUBE_PODCAST_YT_RETRIES", "YOUTUBE_SCHEDULE_AFTER_HOURS", "segment_duration_minutes",
})

# ── float 型配置键 ──
FLOAT_KEYS: frozenset[str] = frozenset({
    "LONG_AUDIO_PART_TARGET_HOURS", "LONG_AUDIO_SPLIT_TRIGGER_HOURS", "REQUEST_DELAY",
    "STEREO_OFFSET", "YOUTUBE_PODCAST_AI_RETRY_BASE_SECONDS",
    "YOUTUBE_PODCAST_YT_RETRY_BASE_SECONDS",
})

_TRUTHY = ("true", "1", "yes", "on")


def coerce_config_value(key: str, value):
    """按注册表把配置值转换成正确类型。

    - bool：支持 bool 原值与 "true"/"1"/"yes"/"on" 字符串（不区分大小写）
    - int / float：转换失败时原样返回，交给调用方决定是否忽略
    - 其余键原样返回
    """
    if value is None:
        return None
    if key in BOOL_KEYS:
        if isinstance(value, bool):
            return value
        return str(value).strip().lower() in _TRUTHY
    if key in INT_KEYS:
        try:
            return int(str(value).strip())
        except (ValueError, TypeError):
            return value
    if key in FLOAT_KEYS:
        try:
            return float(str(value).strip())
        except (ValueError, TypeError):
            return value
    return value
