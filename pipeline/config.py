"""运行核心：配置管理。

对应原 runtime_core.py:
- DEFAULT_RUNTIME_CONFIG（行 8-79）
- apply_runtime_config（行 81-96）
- 顶层模块级配置全局（被 globals().update 写入）
- POSTGRES_SCHEMA / SUPPORTED_AUDIO_EXTENSIONS（行 111-112）

设计：所有配置项作为 config 模块的模块级全局暴露，
apply_runtime_config() 通过 globals().update(merged) 写入本模块，
其它模块用 `from . import config as cfg` + `cfg.MAX_RETRIES` 读取，
行为与原文件完全一致（运行时读取最新值）。

并发隔离（重要）：
- unified_worker 在同一进程内用多线程并发处理多个流水线任务；
- 每个任务调用 apply_runtime_config(job_config) 时，除更新模块全局（作为
  无线程上下文时的兜底默认值）外，还会写入该线程专属的配置快照；
- 模块 `__getattribute__` 优先读取当前线程的快照，从而保证
  PROJECT_FLAG / YOUTUBE_CHANNEL_NAME / YOUTUBE_* 等任务级配置不会在
  并发任务之间串台（历史上曾因串台导致 A 频道上传的视频被 B 频道做播放列表同步）。
"""
from __future__ import annotations

import sys
import threading
import types

# ---------------------------------------------------------------------------
# 线程级运行配置（unified_worker 多线程并发任务隔离）
# ---------------------------------------------------------------------------
_tls = threading.local()


def _current_thread_overrides():
    return getattr(_tls, "runtime_config", None)


def current_thread_snapshot() -> dict | None:
    """返回当前线程的配置快照副本（供任务内部线程池的子线程继承）。

    threading.local 不会被新线程继承：流水线任务线程里起的 ThreadPoolExecutor
    子线程若直接读 cfg.*，会回落到模块全局（可能已被其它并发任务覆盖）。
    在父线程取快照，子线程入口调用 adopt_thread_snapshot(snapshot) 即可隔离。
    """
    overrides = _current_thread_overrides()
    return dict(overrides) if overrides is not None else None


def adopt_thread_snapshot(snapshot: dict | None) -> bool:
    """把父线程的配置快照绑定到当前线程。snapshot 为空时不做任何事。"""
    if not snapshot:
        return False
    _tls.runtime_config = dict(snapshot)
    return True


class _ConfigModule(types.ModuleType):
    """配置模块：属性读取优先命中当前线程的配置快照，再回落模块全局默认值。"""

    def __getattribute__(self, name):
        if not name.startswith("__"):
            overrides = getattr(_tls, "runtime_config", None)
            if overrides is not None and name in overrides:
                return overrides[name]
        return types.ModuleType.__getattribute__(self, name)

    def __setattr__(self, name, value):
        # 兼容 `cfg.X = value` / monkeypatch.setattr(cfg, "X", value)：同步写入当前线程快照
        types.ModuleType.__setattr__(self, name, value)
        overrides = getattr(_tls, "runtime_config", None)
        if overrides is not None and name in overrides:
            overrides[name] = value


sys.modules[__name__].__class__ = _ConfigModule

# ---------------------------------------------------------------------------
# PostgreSQL schema 常量（原文件行 112）
# ---------------------------------------------------------------------------
POSTGRES_SCHEMA = "public"

# ---------------------------------------------------------------------------
# 支持的音频扩展名（原文件行 111）
# ---------------------------------------------------------------------------
SUPPORTED_AUDIO_EXTENSIONS = (".mp3", ".wav", ".flac", ".m4a", ".ogg", ".aac", ".wma")

# ---------------------------------------------------------------------------
# 视频时长硬限制（非运行配置项，避免被数据库配置覆盖）
# ---------------------------------------------------------------------------
# YouTube 单个视频上限 12 小时；分片规划预留安全余量，抵消元数据漂移与封装误差。
YOUTUBE_MAX_VIDEO_DURATION_SECONDS = 43200
YOUTUBE_DURATION_SAFETY_MARGIN_SECONDS = 600
YOUTUBE_MAX_PLANNED_DURATION_SECONDS = (
    YOUTUBE_MAX_VIDEO_DURATION_SECONDS - YOUTUBE_DURATION_SAFETY_MARGIN_SECONDS
)
# 章节时长字段缺失/无法解析时的保守回退值（秒），避免按 1 秒误判为超短章节。
UNKNOWN_CHAPTER_DURATION_FALLBACK_SECONDS = 1800

# ---------------------------------------------------------------------------
# DEFAULT_RUNTIME_CONFIG（原文件行 8-79）
# ---------------------------------------------------------------------------
DEFAULT_RUNTIME_CONFIG = {
    "POSTGRES_DSN": "",
    "YOUTUBE_CHANNEL_NAME": "",
    "MAX_PROCESS_COUNT": 10,
    "PROJECT_FLAG": "",
    "OUTPUT_ROOT": "/data/output",
    "TARGET_CATEGORY": "文学小说",
    "DOWNLOAD_WORKERS": 2,
    "REQUEST_DELAY": 0.3,
    "REQUEST_TIMEOUT": 300,
    # ── 统一 AI 服务（文本 + 图片都走这一套） ──
    "AI_API_BASE_URL": "http://45.13.214.22:3000/v1",
    "AI_API_KEY": "",
    "AI_PROVIDERS": "",
    "AI_TEXT_CHAIN": "",
    "AI_IMAGE_CHAIN": "",
    "AI_TEXT_MODEL": "gpt-6-mini",
    "AI_TEXT_MODEL_FALLBACK": "gpt-6",
    "AI_IMAGE_MODEL": "gpt-image-2.6",
    "AI_CONNECT_TIMEOUT": 30,
    "AI_TEXT_TIMEOUT": 120,
    "AI_IMAGE_TIMEOUT": 300,
    "AI_MAX_RETRIES": 3,
    "MAX_RETRIES": 3,
    "AUDIO_DOWNLOAD_CONNECT_TIMEOUT": 20,
    "AUDIO_DOWNLOAD_READ_TIMEOUT": 90,
    "AUDIO_DOWNLOAD_MAX_RETRY_ATTEMPTS": 12,
    "AUDIO_DOWNLOAD_MAX_TOTAL_SECONDS": 1800,
    "AUDIO_DOWNLOAD_STUCK_LOG_INTERVAL_SECONDS": 30,
    "MIN_BOOK_DURATION_SECONDS": 1800,
    "SKIP_EXISTING": True,
    "FORCE_REPROCESS": False,
    "LONG_AUDIO_SPLIT_TRIGGER_HOURS": 11.5,
    "LONG_AUDIO_PART_TARGET_HOURS": 11.0,
    "BOOK_STATE_TABLE": "book_processing_states",
    "CLEANUP_COMPLETED_SPLIT_STATES": True,
    "PRIORITIZE_INTERRUPTED_BOOKS": True,
    "QUIET_RUNTIME_OUTPUT": True,
    "ENABLE_DEEPFILTER": True,
    "segment_duration_minutes": 60,
    "DEEPFILTER_WORKERS": 1,
    "ENABLE_COVER_GENERATION": True,
    "CLOUD_RUNTIME_SETTINGS_TABLE": "channel_runtime_settings",
    "ENABLE_SEO_GENERATION": True,
    "ENABLE_YOUTUBE_UPLOAD": True,
    "YOUTUBE_PRIVACY_STATUS": "schedule",
    "YOUTUBE_SCHEDULE_AFTER_HOURS": 24,
    "YOUTUBE_DAILY_PUBLISH_LIMIT": 3,
    "YOUTUBE_CATEGORY_ID": "",
    "YOUTUBE_DEFAULT_LANGUAGE": "zh-CN",
    "ENABLE_YOUTUBE_TRADITIONAL_LOCALIZATION": True,
    "YOUTUBE_LOCALIZATION_LOCALES": "zh-TW,zh-HK,zh-SG,zh-Hant",
    "YOUTUBE_TRADITIONAL_LOCALE": "zh-TW",
    "YOUTUBE_TRADITIONAL_OPENCC_CONFIG": "s2t",
    "ENABLE_AUTO_INSTALL_OPENCC": True,
    "APPEND_TAGS_TO_TITLE": False,
    "APPEND_TAGS_TO_DESC": True,
    "ENABLE_VIDEO_GENERATION": True,
    "VIDEO_RESOLUTION": "1080p",
    # 上传体积优化：源音频约 124kbps，192k 输出属无效膨胀；96k 可省约一半上传流量
    "AUDIO_BITRATE_KBPS": 96,
    # 视频流编码（静态封面 + 音频）：veryfast + crf26 + 600s 关键帧间隔，视频流约为 ultrafast 的 1/5
    "VIDEO_X264_PRESET": "veryfast",
    "VIDEO_X264_CRF": 26,
    "VIDEO_KEYFRAME_INTERVAL": 600,
    "LOCAL_MUSIC_DIR": "/data/music",
    "ENABLE_BGM_MIX": True,
    "MUSIC_DIR": "/data/music",
    "VOLUME_OFFSET_DB": -25,
    "HIGHPASS_FREQ": 150,
    "FADE_DURATION_MS": 3000,
    "MIN_VOLUME_DB": -40,
    "ENABLE_DYNAMIC_VOLUME": True,
    "ENABLE_SPECTRAL_SHAPING": True,
    "STEREO_OFFSET": 0.0,
    "BGM_DUCKING_MODE": "sidechain",
    "BGM_BASE_GAIN_DB": -15,
    "BGM_DUCK_THRESHOLD_DB": -30,
    "BGM_DUCK_THRESHOLD_OFFSET_DB": -5,
    "BGM_DUCK_RATIO": 8,
    "BGM_DUCK_ATTACK_MS": 5,
    "BGM_DUCK_RELEASE_MS": 400,
    "BGM_INTRO_OUTRO_SECONDS": 5,
    "PIPELINE_TASK_ID": "",
    # TG Bot Token 支持逗号分隔的多个 Token（多 Bot 轮换下载）
    # 每个文件用 DB 中记录的 telegram_bot_user_id 匹配对应的 Token
    "TG_BOT_TOKEN": "",
    "TG_CHAT_ID": "",
    "ENABLE_TG_AUDIO_CACHE": True,
    "ONLY_TG_CACHED_BOOKS": False,
    "TG_SERIAL_DOWNLOAD": True,
    "TG_DOWNLOAD_INTERVAL_SECONDS": 5,
    # HF 音频缓存（三级取源第一级）：公开 dataset 镜像 TG 已降噪缓存，
    # key 布局 audio/<book_id>/<chapter_id>.mp3，直链匿名可下、支持 Range
    "ENABLE_HF_AUDIO_CACHE": True,
    "HF_AUDIO_REPO": "PeterllTaylor/tg-aduio",
    "HF_AUDIO_REVISION": "main",
    "HF_AUDIO_TOKEN": "",
    "HF_AUDIO_TIMEOUT_SECONDS": 300,
    # VPS 中继地址（HF Worker 外包模式专用，本机自跑留空）
    # TELEGRAM_API_BASE: HF 无法直连 api.telegram.org，经 VPS /tg-api/ 代理
    # YOUTUBE_OAUTH_BASE: HF 不持有 YouTube refresh_token，经 VPS /yt-api/<channel>/token 获取短期 access_token 后直连 YouTube 上传
    "TELEGRAM_API_BASE": "",
    "YOUTUBE_OAUTH_BASE": "",
    # VPS 中继共享密钥（调用 /tg-api /yt-api 时通过 X-Relay-Key 头携带）
    "RELAY_API_KEY": "",
    # 频道级 SOCKS5 代理（逗号分隔：频道名1=socks5://[ipv6]:port,频道名2=socks5://[ipv6]:port）
    "YOUTUBE_UPLOAD_PROXIES": "",
    # 任务成功后自动清理 book_dir 中的中间文件（章节音频、降噪音频、MP4、封面等），
    # 仅保留 book_result.json 和 youtube_upload_receipt.json。
    # 断点续跑信息已存储在数据库中，成功后无需保留中间文件。
    "CLEANUP_INTERMEDIATE_FILES_AFTER_SUCCESS": True,
}


def apply_runtime_config(runtime_config: dict | None = None):
    """合并并应用运行配置（对应原文件行 81-93）。

    并发安全：写入模块全局（作为无任务上下文的辅助线程/本机脚本的兜底默认值）
    的同时，写入当前线程专属快照；同进程内其它任务线程互不影响。
    """
    merged = dict(DEFAULT_RUNTIME_CONFIG)
    if runtime_config:
        merged.update(runtime_config)

    if not str(merged.get("PROJECT_FLAG", "") or "").strip():
        merged["PROJECT_FLAG"] = str(merged.get("YOUTUBE_CHANNEL_NAME", "") or "").strip()

    if not str(merged.get("MUSIC_DIR", "") or "").strip():
        merged["MUSIC_DIR"] = str(merged.get("LOCAL_MUSIC_DIR", "") or "").strip()

    globals().update(merged)
    _tls.runtime_config = dict(merged)
    return merged


def set_config(key, value):
    """回写某个配置项到本模块全局（及当前线程快照）。

    对应原文件中大量 `globals()["KEY"] = ...` 的写回操作。
    """
    globals()[key] = value
    overrides = _current_thread_overrides()
    if overrides is not None:
        overrides[key] = value
    return value


def get_config(key, default=None):
    """读取配置项（等价于其它模块的 cfg.XXX，但支持动态 key；优先读当前线程快照）。"""
    overrides = _current_thread_overrides()
    if overrides is not None and key in overrides:
        return overrides[key]
    return globals().get(key, default)


def relay_headers() -> dict:
    """返回访问 VPS 中继（/tg-api、/yt-api）时需要的鉴权请求头。

    未配置 RELAY_API_KEY（本机直连模式）时返回空 dict，不影响直连请求。
    """
    key = str(get_config("RELAY_API_KEY", "") or "").strip()
    return {"X-Relay-Key": key} if key else {}


# 音频码率允许范围（kbps）：32 为语音下限，320 为 mp3 上限
AUDIO_BITRATE_KBPS_MIN = 32
AUDIO_BITRATE_KBPS_MAX = 320


def audio_bitrate_kbps() -> int:
    """最终音频输出码率（kbps），读取 AUDIO_BITRATE_KBPS 并夹到 32~320，异常回退 96。

    所有会写进最终上传文件的音频编码（BGM 混音、DeepFilter 降噪回写、封装 AAC 回退）
    统一调用本函数，避免各处硬编码 192k 造成上传体积膨胀。
    """
    try:
        value = int(get_config("AUDIO_BITRATE_KBPS", 96) or 96)
    except (TypeError, ValueError):
        value = 96
    return max(AUDIO_BITRATE_KBPS_MIN, min(AUDIO_BITRATE_KBPS_MAX, value))


# x264 预设允许值（与 ffmpeg -preset 取值一致，按编码速度从快到慢排列）
VIDEO_X264_PRESETS = (
    "ultrafast", "superfast", "veryfast", "faster", "fast", "medium", "slow", "slower", "veryslow",
)


def video_encode_options() -> dict:
    """视频流编码参数：preset / crf / 关键帧间隔（秒，1fps 下即帧数）。

    读取 VIDEO_X264_PRESET / VIDEO_X264_CRF / VIDEO_KEYFRAME_INTERVAL，
    非法值回退默认 veryfast / 26 / 600；CRF 夹到 x264 合法区间 16~51，
    保证 ffmpeg 命令行始终合法。
    """
    preset = str(get_config("VIDEO_X264_PRESET", "veryfast") or "veryfast").strip().lower()
    if preset not in VIDEO_X264_PRESETS:
        preset = "veryfast"
    try:
        crf = int(get_config("VIDEO_X264_CRF", 26) or 26)
    except (TypeError, ValueError):
        crf = 26
    crf = max(16, min(51, crf))
    try:
        keyint = int(get_config("VIDEO_KEYFRAME_INTERVAL", 600) or 600)
    except (TypeError, ValueError):
        keyint = 600
    keyint = max(1, min(3600, keyint))
    return {"preset": preset, "crf": crf, "keyint": keyint}


# ---------------------------------------------------------------------------
# 模块级占位：apply_runtime_config() 会把这些键写进本模块 globals。
# 此处显式声明一份，保证：
#   1) IDE / 类型检查器可见；
#   2) 其它模块顶层 `from . import config as cfg` 后 `cfg.MAX_RETRIES`
#      在 import 时即有值（原文件依赖 import 时求值的默认值，如函数签名默认值）。
# 注意：值必须与 DEFAULT_RUNTIME_CONFIG 的默认一致。
# ---------------------------------------------------------------------------
POSTGRES_DSN = ""
YOUTUBE_CHANNEL_NAME = ""
MAX_PROCESS_COUNT = 10
PROJECT_FLAG = ""
OUTPUT_ROOT = "/data/output"
TARGET_CATEGORY = "文学小说"
DOWNLOAD_WORKERS = 2
REQUEST_DELAY = 0.3
REQUEST_TIMEOUT = 300
AI_API_BASE_URL = "http://45.13.214.22:3000/v1"
AI_API_KEY = ""
AI_PROVIDERS = ""
AI_TEXT_CHAIN = ""
AI_IMAGE_CHAIN = ""
AI_TEXT_MODEL = "gpt-6-mini"
AI_TEXT_MODEL_FALLBACK = "gpt-6"
AI_IMAGE_MODEL = "gpt-image-2.6"
AI_CONNECT_TIMEOUT = 30
AI_TEXT_TIMEOUT = 120
AI_IMAGE_TIMEOUT = 300
AI_MAX_RETRIES = 3
MAX_RETRIES = 3
AUDIO_DOWNLOAD_CONNECT_TIMEOUT = 20
AUDIO_DOWNLOAD_READ_TIMEOUT = 90
AUDIO_DOWNLOAD_MAX_RETRY_ATTEMPTS = 12
AUDIO_DOWNLOAD_MAX_TOTAL_SECONDS = 1800
AUDIO_DOWNLOAD_STUCK_LOG_INTERVAL_SECONDS = 30
MIN_BOOK_DURATION_SECONDS = 1800
SKIP_EXISTING = True
FORCE_REPROCESS = False
LONG_AUDIO_SPLIT_TRIGGER_HOURS = 11.5
LONG_AUDIO_PART_TARGET_HOURS = 11.0
BOOK_STATE_TABLE = "book_processing_states"
CLEANUP_COMPLETED_SPLIT_STATES = True
PRIORITIZE_INTERRUPTED_BOOKS = True
QUIET_RUNTIME_OUTPUT = True
ENABLE_DEEPFILTER = True
segment_duration_minutes = 60
DEEPFILTER_WORKERS = 1
ENABLE_COVER_GENERATION = True
CLOUD_RUNTIME_SETTINGS_TABLE = "channel_runtime_settings"
ENABLE_SEO_GENERATION = True
ENABLE_YOUTUBE_UPLOAD = True
YOUTUBE_PRIVACY_STATUS = "schedule"
YOUTUBE_SCHEDULE_AFTER_HOURS = 24
YOUTUBE_DAILY_PUBLISH_LIMIT = 3
YOUTUBE_CATEGORY_ID = ""
YOUTUBE_DEFAULT_LANGUAGE = "zh-CN"
ENABLE_YOUTUBE_TRADITIONAL_LOCALIZATION = True
YOUTUBE_LOCALIZATION_LOCALES = "zh-TW,zh-HK,zh-SG,zh-Hant"
YOUTUBE_TRADITIONAL_LOCALE = "zh-TW"
YOUTUBE_TRADITIONAL_OPENCC_CONFIG = "s2t"
ENABLE_AUTO_INSTALL_OPENCC = True
APPEND_TAGS_TO_TITLE = False
APPEND_TAGS_TO_DESC = True
ENABLE_VIDEO_GENERATION = True
VIDEO_RESOLUTION = "1080p"
AUDIO_BITRATE_KBPS = 96
VIDEO_X264_PRESET = "veryfast"
VIDEO_X264_CRF = 26
VIDEO_KEYFRAME_INTERVAL = 600
LOCAL_MUSIC_DIR = "/data/music"
ENABLE_BGM_MIX = True
MUSIC_DIR = "/data/music"
VOLUME_OFFSET_DB = -25
HIGHPASS_FREQ = 150
FADE_DURATION_MS = 3000
MIN_VOLUME_DB = -40
ENABLE_DYNAMIC_VOLUME = True
ENABLE_SPECTRAL_SHAPING = True
STEREO_OFFSET = 0.0
BGM_DUCKING_MODE = "sidechain"
BGM_BASE_GAIN_DB = -15
BGM_DUCK_THRESHOLD_DB = -30
BGM_DUCK_THRESHOLD_OFFSET_DB = -5
BGM_DUCK_RATIO = 8
BGM_DUCK_ATTACK_MS = 5
BGM_DUCK_RELEASE_MS = 400
BGM_INTRO_OUTRO_SECONDS = 5
PIPELINE_TASK_ID = ""
TG_BOT_TOKEN = ""
TG_CHAT_ID = ""
ENABLE_TG_AUDIO_CACHE = True
ONLY_TG_CACHED_BOOKS = False
TG_SERIAL_DOWNLOAD = True
TG_DOWNLOAD_INTERVAL_SECONDS = 5
ENABLE_HF_AUDIO_CACHE = True
HF_AUDIO_REPO = "PeterllTaylor/tg-aduio"
HF_AUDIO_REVISION = "main"
HF_AUDIO_TOKEN = ""
HF_AUDIO_TIMEOUT_SECONDS = 300
TELEGRAM_API_BASE = ""
YOUTUBE_OAUTH_BASE = ""
RELAY_API_KEY = ""
CLEANUP_INTERMEDIATE_FILES_AFTER_SUCCESS = True

# ---------------------------------------------------------------------------
# Podcast 运行配置（原文件行 8278-8298 由 _PODCAST_RUNTIME_DEFAULTS 二次注入）。
# 此处先以默认值占位；podcast.py 在 import 时会 DEFAULT_RUNTIME_CONFIG.update(...)
# 再 apply_runtime_config()，与原文件等价。
# ---------------------------------------------------------------------------
ENABLE_YOUTUBE_PODCAST_RUNTIME = True
ENABLE_YOUTUBE_PODCAST_UNIFIED_SHOW = True
ENABLE_YOUTUBE_PODCAST_SPLIT_PLAYLIST = True
YOUTUBE_PODCAST_SHOW_TITLE_TEMPLATE = "{channel_name}｜长篇有声书全集"
YOUTUBE_PODCAST_IMAGE_SIZE = 2048
YOUTUBE_PODCAST_IMAGE_MAX_BYTES = 2097152
YOUTUBE_PODCAST_SHOW_PLAYLIST_SETTING_KEY = "podcast_longform_show_playlist_id"
YOUTUBE_PODCAST_AI_RETRY_BASE_SECONDS = 30.0
YOUTUBE_PODCAST_YT_RETRIES = 5
YOUTUBE_PODCAST_YT_RETRY_BASE_SECONDS = 3.0
YOUTUBE_PODCAST_FONT_CACHE_DIRNAME = "_podcast_font_cache"

# ---------------------------------------------------------------------------
# normalize_runtime_source（原文件行 125-131）—— 纯工具函数，无外部依赖
# ---------------------------------------------------------------------------

def normalize_runtime_source(source, default="database"):
    """将运行配置来源标准化为 'database' 或 'local'。"""
    if not source or not str(source).strip():
        return default
    source = str(source).strip().lower()
    if source in ("database", "db", "postgres", "postgresql", "supabase"):
        return "database"
    if source in ("local", "env", "environment"):
        return "local"
    return default


# 首次加载默认配置（对应原文件行 96）
apply_runtime_config()

# ---------------------------------------------------------------------------
# 运行配置快照（原文件行 2974-3019）
# ---------------------------------------------------------------------------
def collect_runtime_config_snapshot():
    return {
        "database_backend": "postgresql",
        "postgres_dsn_configured": bool(str(getattr(sys.modules[__name__], "POSTGRES_DSN", "") or "").strip()),
        "project_flag": getattr(sys.modules[__name__], "PROJECT_FLAG", ""),
        "target_category": getattr(sys.modules[__name__], "TARGET_CATEGORY", ""),
        "max_process_count": getattr(sys.modules[__name__], "MAX_PROCESS_COUNT", 10),
        "long_audio_split_trigger_hours": getattr(sys.modules[__name__], "LONG_AUDIO_SPLIT_TRIGGER_HOURS", 11.5),
        "long_audio_part_target_hours": getattr(sys.modules[__name__], "LONG_AUDIO_PART_TARGET_HOURS", 11.0),
        "book_state_table": getattr(sys.modules[__name__], "BOOK_STATE_TABLE", "book_processing_states"),
        "prioritize_interrupted_books": getattr(sys.modules[__name__], "PRIORITIZE_INTERRUPTED_BOOKS", True),
        "output_root": getattr(sys.modules[__name__], "OUTPUT_ROOT", "/data/output"),
        "download_workers": getattr(sys.modules[__name__], "DOWNLOAD_WORKERS", 2),
        "audio_download_connect_timeout": getattr(sys.modules[__name__], "AUDIO_DOWNLOAD_CONNECT_TIMEOUT", 20),
        "audio_download_read_timeout": getattr(sys.modules[__name__], "AUDIO_DOWNLOAD_READ_TIMEOUT", 90),
        "audio_download_max_retry_attempts": getattr(sys.modules[__name__], "AUDIO_DOWNLOAD_MAX_RETRY_ATTEMPTS", 12),
        "audio_download_max_total_seconds": getattr(sys.modules[__name__], "AUDIO_DOWNLOAD_MAX_TOTAL_SECONDS", 1800),
        "audio_download_stuck_log_interval_seconds": getattr(sys.modules[__name__], "AUDIO_DOWNLOAD_STUCK_LOG_INTERVAL_SECONDS", 30),
        "enable_deepfilter": getattr(sys.modules[__name__], "ENABLE_DEEPFILTER", True),
        "deepfilter_workers": getattr(sys.modules[__name__], "DEEPFILTER_WORKERS", 1),
        "enable_bgm_mix": getattr(sys.modules[__name__], "ENABLE_BGM_MIX", True),
        "music_dir": getattr(sys.modules[__name__], "MUSIC_DIR", "/data/music"),
        "enable_cover_generation": getattr(sys.modules[__name__], "ENABLE_COVER_GENERATION", True),
        "cloud_runtime_settings_table": getattr(sys.modules[__name__], "CLOUD_RUNTIME_SETTINGS_TABLE", "channel_runtime_settings"),
        "ai_api_base_url": getattr(sys.modules[__name__], "AI_API_BASE_URL", "http://45.13.214.22:3000/v1"),
        "ai_api_key_configured": bool(str(getattr(sys.modules[__name__], "AI_API_KEY", "") or "").strip()),
        "ai_text_chain": getattr(sys.modules[__name__], "AI_TEXT_CHAIN", ""),
        "ai_image_chain": getattr(sys.modules[__name__], "AI_IMAGE_CHAIN", ""),
        "ai_providers_configured": bool(str(getattr(sys.modules[__name__], "AI_PROVIDERS", "") or "").strip()),
        "ai_text_model": getattr(sys.modules[__name__], "AI_TEXT_MODEL", "gpt-6-mini"),
        "ai_text_model_fallback": getattr(sys.modules[__name__], "AI_TEXT_MODEL_FALLBACK", "gpt-6"),
        "ai_image_model": getattr(sys.modules[__name__], "AI_IMAGE_MODEL", "gpt-image-2.6"),
        "ai_connect_timeout": getattr(sys.modules[__name__], "AI_CONNECT_TIMEOUT", 30),
        "ai_text_timeout": getattr(sys.modules[__name__], "AI_TEXT_TIMEOUT", 120),
        "ai_image_timeout": getattr(sys.modules[__name__], "AI_IMAGE_TIMEOUT", 300),
        "ai_max_retries": getattr(sys.modules[__name__], "AI_MAX_RETRIES", 3),
        "enable_seo_generation": getattr(sys.modules[__name__], "ENABLE_SEO_GENERATION", True),
        "enable_video_generation": getattr(sys.modules[__name__], "ENABLE_VIDEO_GENERATION", True),
        "enable_youtube_upload": getattr(sys.modules[__name__], "ENABLE_YOUTUBE_UPLOAD", True),
        "youtube_channel_name": getattr(sys.modules[__name__], "YOUTUBE_CHANNEL_NAME", ""),
        "youtube_privacy_status": getattr(sys.modules[__name__], "YOUTUBE_PRIVACY_STATUS", "schedule"),
        "youtube_schedule_after_hours": getattr(sys.modules[__name__], "YOUTUBE_SCHEDULE_AFTER_HOURS", 24),
        "youtube_schedule_local_timezone": "Asia/Shanghai",
        "youtube_daily_publish_limit": getattr(sys.modules[__name__], "YOUTUBE_DAILY_PUBLISH_LIMIT", 3),
    }


# ---------------------------------------------------------------------------
# 运行配置校验（原文件行 3120-3271）
# 注意：函数内 lazy-import runtime.log 以避免 config→runtime 循环依赖。
# ---------------------------------------------------------------------------
def validate_runtime_config():
    from .runtime import log as _vlog

    errors = []
    warnings = []
    ai_features_enabled = bool(getattr(sys.modules[__name__], "ENABLE_COVER_GENERATION", True)
                               or getattr(sys.modules[__name__], "ENABLE_SEO_GENERATION", True))
    ai_api_key = str(getattr(sys.modules[__name__], "AI_API_KEY", "") or "").strip()

    if not str(getattr(sys.modules[__name__], "POSTGRES_DSN", "") or "").strip():
        errors.append("POSTGRES_DSN 为空")
    if not str(getattr(sys.modules[__name__], "OUTPUT_ROOT", "")).strip():
        errors.append("OUTPUT_ROOT 为空")
    if not str(getattr(sys.modules[__name__], "BOOK_STATE_TABLE", "")).strip():
        errors.append("BOOK_STATE_TABLE 为空")
    if not str(getattr(sys.modules[__name__], "CLOUD_RUNTIME_SETTINGS_TABLE", "")).strip():
        errors.append("CLOUD_RUNTIME_SETTINGS_TABLE 为空")
    try:
        split_trigger_hours = float(getattr(sys.modules[__name__], "LONG_AUDIO_SPLIT_TRIGGER_HOURS", 11.5) or 11.5)
    except Exception:
        split_trigger_hours = 11.5
    try:
        part_target_hours = float(getattr(sys.modules[__name__], "LONG_AUDIO_PART_TARGET_HOURS", 11.0) or 11.0)
    except Exception:
        part_target_hours = 11.0
    if split_trigger_hours <= 0:
        errors.append("LONG_AUDIO_SPLIT_TRIGGER_HOURS 必须大于 0")
    if part_target_hours <= 0:
        errors.append("LONG_AUDIO_PART_TARGET_HOURS 必须大于 0")
    if part_target_hours > split_trigger_hours:
        warnings.append("LONG_AUDIO_PART_TARGET_HOURS 大于触发阈值，建议设成略小于 12 小时更稳")
    if bool(getattr(sys.modules[__name__], "ENABLE_YOUTUBE_UPLOAD", True)) and not str(
        getattr(sys.modules[__name__], "YOUTUBE_CHANNEL_NAME", "") or ""
    ).strip():
        errors.append("已开启 YouTube 上传，但 YOUTUBE_CHANNEL_NAME 为空")
    try:
        audio_connect_timeout = int(getattr(sys.modules[__name__], "AUDIO_DOWNLOAD_CONNECT_TIMEOUT", 0) or 0)
    except Exception:
        audio_connect_timeout = 0
    try:
        audio_read_timeout = int(getattr(sys.modules[__name__], "AUDIO_DOWNLOAD_READ_TIMEOUT", 0) or 0)
    except Exception:
        audio_read_timeout = 0
    try:
        audio_max_attempts = int(getattr(sys.modules[__name__], "AUDIO_DOWNLOAD_MAX_RETRY_ATTEMPTS", 0) or 0)
    except Exception:
        audio_max_attempts = 0
    try:
        audio_max_total_seconds = int(getattr(sys.modules[__name__], "AUDIO_DOWNLOAD_MAX_TOTAL_SECONDS", 0) or 0)
    except Exception:
        audio_max_total_seconds = 0
    try:
        audio_stuck_log_interval = int(getattr(sys.modules[__name__], "AUDIO_DOWNLOAD_STUCK_LOG_INTERVAL_SECONDS", 0) or 0)
    except Exception:
        audio_stuck_log_interval = 0
    try:
        ai_connect_timeout = int(getattr(sys.modules[__name__], "AI_CONNECT_TIMEOUT", 0) or 0)
    except Exception:
        ai_connect_timeout = 0
    try:
        ai_text_timeout = int(getattr(sys.modules[__name__], "AI_TEXT_TIMEOUT", 0) or 0)
    except Exception:
        ai_text_timeout = 0
    try:
        ai_image_timeout = int(getattr(sys.modules[__name__], "AI_IMAGE_TIMEOUT", 0) or 0)
    except Exception:
        ai_image_timeout = 0
    try:
        ai_max_retries = int(getattr(sys.modules[__name__], "AI_MAX_RETRIES", 0) or 0)
    except Exception:
        ai_max_retries = 0
    if audio_connect_timeout <= 0:
        errors.append("AUDIO_DOWNLOAD_CONNECT_TIMEOUT 必须大于 0")
    if audio_read_timeout <= 0:
        errors.append("AUDIO_DOWNLOAD_READ_TIMEOUT 必须大于 0")
    if audio_max_attempts <= 0:
        errors.append("AUDIO_DOWNLOAD_MAX_RETRY_ATTEMPTS 必须大于 0")
    if audio_max_total_seconds <= 0:
        errors.append("AUDIO_DOWNLOAD_MAX_TOTAL_SECONDS 必须大于 0")
    if audio_stuck_log_interval <= 0:
        errors.append("AUDIO_DOWNLOAD_STUCK_LOG_INTERVAL_SECONDS 必须大于 0")
    if ai_connect_timeout <= 0:
        errors.append("AI_CONNECT_TIMEOUT 必须大于 0")
    if ai_text_timeout <= 0:
        errors.append("AI_TEXT_TIMEOUT 必须大于 0")
    if ai_image_timeout <= 0:
        errors.append("AI_IMAGE_TIMEOUT 必须大于 0")
    if ai_max_retries <= 0:
        errors.append("AI_MAX_RETRIES 必须大于 0")
    # 音乐下载已移至部署脚本 + entrypoint.sh，不再需要 pipeline 验证
    import os as _vos
    if bool(getattr(sys.modules[__name__], "ENABLE_BGM_MIX", True)):
        music_dir = str(getattr(sys.modules[__name__], "MUSIC_DIR", "")).strip()
        if not music_dir or not _vos.path.exists(music_dir):
            warnings.append("已开启 BGM 混音，但本地 MUSIC_DIR 不存在；混音阶段会跳过")
    if ai_features_enabled:
        _legacy_ai_ok = bool(ai_api_key) and bool(
            str(getattr(sys.modules[__name__], "AI_API_BASE_URL", "") or "").strip()
        )
        _chain_ai_ok = False
        try:
            import json as _vjson

            _providers_raw = str(getattr(sys.modules[__name__], "AI_PROVIDERS", "") or "").strip()
            _chain_raw = (
                str(getattr(sys.modules[__name__], "AI_TEXT_CHAIN", "") or "").strip()
                or str(getattr(sys.modules[__name__], "AI_IMAGE_CHAIN", "") or "").strip()
            )
            if _providers_raw and _chain_raw:
                _providers_map = _vjson.loads(_providers_raw)
                if isinstance(_providers_map, dict):
                    _chain_ai_ok = any(
                        isinstance(v, dict)
                        and str(v.get("base_url") or "").strip()
                        for v in _providers_map.values()
                    )
        except Exception:
            _chain_ai_ok = False
        if not (_legacy_ai_ok or _chain_ai_ok):
            errors.append(
                "启用 AI 生成时，需配置旧字段 AI_API_KEY + AI_API_BASE_URL，"
                "或在 AI_PROVIDERS + AI_TEXT_CHAIN/AI_IMAGE_CHAIN 中配置可用通道"
            )
    if str(getattr(sys.modules[__name__], "YOUTUBE_PRIVACY_STATUS", "")).strip().lower() == "schedule":
        try:
            hours = int(getattr(sys.modules[__name__], "YOUTUBE_SCHEDULE_AFTER_HOURS", 0) or 0)
        except Exception:
            hours = 0
        if hours <= 0:
            warnings.append("YOUTUBE_PRIVACY_STATUS=schedule 但预约小时数不大于 0，将回退到最小值 1")

    for msg in warnings:
        _vlog.warning("配置提醒：%s", msg)

    if errors:
        raise ValueError("；".join(errors))

    _vlog.info("✅ 运行配置校验通过")
