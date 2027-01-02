"""VPS 中继调度器 — HF 外包架构的枢纽。

五项职能：
1. 调度流水线 Worker（后台线程筛选 TG 缓存完整书 → 写入 hf_jobs → 触发空闲 Worker）
2. TG API 中继（/tg-api/<path>）— 代理转发到 api.telegram.org
3. YouTube OAuth 中继（/yt-api/<channel>/<action>）— 持本地凭证代理 YouTube API
4. 配置/密钥分发（/api/pipeline-config, /api/test-config）— 动态分发，凭证不落地 HF
5. 结果回调（/api/callback）— 接收 Worker 完成通知 + 整书完成 TG 通知

部署：与当前项目同一 VPS，通过 docker-compose 启动，连接同一个 PostgreSQL。
"""

from __future__ import annotations

import os
import re
import hmac
import base64
import json
import time
import uuid
import hashlib
import logging
import threading
import tempfile
import subprocess
from contextlib import contextmanager
from datetime import datetime, timezone, timedelta
from zoneinfo import ZoneInfo

import requests
import psycopg
from psycopg import sql as pg_sql
from psycopg.types.json import Jsonb
from concurrent.futures import ThreadPoolExecutor
from flask import Flask, request, jsonify, Response, redirect
from googleapiclient.errors import HttpError

# ═══════════════════════════════════════════════════════════
# 配置
# ═══════════════════════════════════════════════════════════

POSTGRES_DSN = os.environ.get("POSTGRES_DSN", "")
WORKER_URLS = [
    u.strip() for u in os.environ.get("WORKER_URLS", "").split(",") if u.strip()
]
WEB_PORT = int(os.environ.get("WEB_PORT", "38080"))
WEB_PASSWORD = os.environ.get("WEB_PASSWORD", "")
CHECK_INTERVAL = int(os.environ.get("CHECK_INTERVAL", "15"))
# 心跳超时判定：Worker 每 60s 续约 heartbeat_at，正常任务不会超时；15 分钟无心跳即视为 Worker 已挂
STUCK_TIMEOUT_M = int(os.environ.get("STUCK_TIMEOUT_M", "15"))
CLEANUP_INTERVAL = int(os.environ.get("CLEANUP_INTERVAL", "600"))
YT_OAUTH_DIR = os.environ.get("YT_OAUTH_DIR", "/data/oauth_tokens")

# 面板配置文件（运行时可修改，不依赖环境变量重启）
_CONFIG_FILE = os.environ.get("RELAY_CONFIG_FILE", "/data/relay_config.json")
# 配置迁移版本：v2 = 移除已迁移到后端的 pipeline_* 覆盖键 + 旧默认卡死超时 1440m 迁移为 15m
# v3 = Worker 槽位 0 语义由「跟随环境变量」改为「不限制」；v4 = 流水线/测试槽位合并为统一共享槽位池
_CONFIG_VERSION = 5
_DEFAULT_WORKER_SLOTS = 2
_runtime_config_lock = threading.Lock()
_runtime_config: dict = {
    "config_version": _CONFIG_VERSION,
    # ── 中继自身配置 ──
    "worker_urls": WORKER_URLS,
    "scheduler_running": False,
    "check_interval": CHECK_INTERVAL,
    "stuck_timeout_m": STUCK_TIMEOUT_M,
    "cleanup_interval": CLEANUP_INTERVAL,
    "web_password": WEB_PASSWORD,
    "scheduler_random_worker": True,  # 随机选择空闲 Worker 分配任务
    # ── Worker 槽位配置（分发给 HF Worker，动态生效；流水线/测试共享同一槽位池）──
    # 0 = 不限制，1~16 = 并发上限，默认 2（3 台 Worker × 2 = 6 个并发实例）
    "worker_slots": int(os.environ.get(
        "WORKER_SLOTS",
        os.environ.get("WORKER_PIPELINE_SLOTS", str(_DEFAULT_WORKER_SLOTS)),
    )),
    # 注：流水线行为配置（降噪/TG缓存/强制重跑/YouTube 每日上限等）统一由后端「全局设置」
    # 与频道配置（global_settings / channel_configs）管理，中继不再保存副本，避免双份配置漂移。
    # ── GitHub Actions 扩容（混合模式）──
    # 仅当 HF 槽位全部满载且 pending > gh_backlog_threshold 时，向 gh_accounts 账号池派发溢出任务
    "gh_enabled": False,
    "gh_backlog_threshold": 6,
    "gh_max_concurrent": 4,
    "gh_poll_interval": 20,
    # 账号元素：{id, name, owner, repo, workflow, ref, token, proxy, max_concurrent, enabled, note}
    "gh_accounts": [],
}

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("vps_relay")

app = Flask(__name__)

# 屏蔽 werkzeug 每次请求的 INFO 日志（面板轮询产生的 GET /api/status 等干扰信息）
logging.getLogger("werkzeug").setLevel(logging.WARNING)

# 共享工具
import sys as _sys
_sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from shared import upsert_worker_stats as _shared_upsert_worker_stats, normalize_text_items as _shared_normalize_text_items, parse_category_filter as _shared_parse_category_filter

# 共享配置类型注册表（与后端 config_schema / pipeline 同一份定义；镜像内位于 /app/config_registry.py）
try:
    from config_registry import coerce_config_value as _coerce_config_value
except ImportError:  # 直接从源码目录运行时回退到 pipeline 包
    _pipeline_dir = os.path.join(
        os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))), "pipeline"
    )
    if _pipeline_dir not in _sys.path:
        _sys.path.insert(0, _pipeline_dir)
    from config_registry import coerce_config_value as _coerce_config_value

# ═══════════════════════════════════════════════════════════
# 轻量健康检查（供 Docker HEALTHCHECK 使用，不查库不查 Worker）
# ═══════════════════════════════════════════════════════════

@app.route("/health", methods=["GET"])
def health():
    return jsonify({"ok": True}), 200


# ═══════════════════════════════════════════════════════════
# 数据库工具
# ═══════════════════════════════════════════════════════════

try:
    from psycopg_pool import ConnectionPool as _ConnectionPool
except Exception:  # psycopg_pool 未安装时回退为每次新建连接
    _ConnectionPool = None

_conn_pool = None
_conn_pool_lock = threading.Lock()


def _get_pool():
    """懒初始化连接池（进程内单例；初始化失败时返回 None 走直连回退）。"""
    global _conn_pool
    if _ConnectionPool is None or not POSTGRES_DSN:
        return None
    if _conn_pool is not None:
        return _conn_pool
    with _conn_pool_lock:
        if _conn_pool is None:
            try:
                _conn_pool = _ConnectionPool(
                    conninfo=POSTGRES_DSN,
                    min_size=1,
                    max_size=max(1, int(os.environ.get("RELAY_DB_POOL_MAX", "4"))),
                    timeout=10,
                    open=True,
                    name="vps_relay",
                )
            except Exception as e:
                logger.warning("[DB] 初始化连接池失败，回退为每次新建连接: %s", e)
                return None
        return _conn_pool


@contextmanager
def _get_conn():
    """获取 PostgreSQL 连接（优先复用连接池；正常退出时提交事务）。"""
    if not POSTGRES_DSN:
        raise RuntimeError("POSTGRES_DSN 未配置")
    pool = _get_pool()
    if pool is not None:
        with pool.connection() as conn:
            yield conn
    else:
        with psycopg.connect(POSTGRES_DSN, autocommit=False) as conn:
            yield conn


def _fetch_one(query, params=None):
    with _get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(query, params or ())
            row = cur.fetchone()
            if row:
                cols = [d.name for d in cur.description]
                return dict(zip(cols, row))
    return None


def _fetch_all(query, params=None):
    with _get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(query, params or ())
            rows = cur.fetchall()
            cols = [d.name for d in cur.description]
            return [dict(zip(cols, r)) for r in rows]
    return []


def _execute(query, params=None):
    with _get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(query, params or ())
            rowcount = cur.rowcount
        conn.commit()
    return rowcount


def _fetch_global_setting(key: str) -> str:
    """从 global_settings 读取（复用当前项目的全局设置表）。"""
    row = _fetch_one("SELECT setting_value FROM public.global_settings WHERE setting_key = %s", (key,))
    return row["setting_value"] if row else ""


def _get_channel_proxy(channel_name: str) -> str:
    """从 channels 表读取频道代理地址，未配置则返回空字符串。"""
    row = _fetch_one("SELECT proxy FROM public.channels WHERE channel_name = %s", (channel_name,))
    if not row:
        return ""
    return str(row.get("proxy") or "").strip()


def _extract_proxy_host(proxy_url: str) -> str:
    """从 socks5://[ipv6]:port 或 socks5://host:port 中提取主机。"""
    addr = proxy_url.split("://", 1)[-1]
    if "@" in addr:
        addr = addr.split("@", 1)[-1]
    if addr.startswith("["):
        return addr.split("]")[0][1:]
    return addr.rsplit(":", 1)[0]


def _extract_proxy_port(proxy_url: str) -> int:
    """从 socks5://[ipv6]:port 或 socks5://host:port 中提取端口。"""
    addr = proxy_url.split("://", 1)[-1]
    if "@" in addr:
        addr = addr.split("@", 1)[-1]
    port_str = addr.rsplit(":", 1)[-1]
    return int(port_str)


def _extract_proxy_user(proxy_url: str) -> str:
    """从 socks5://user:pass@host:port 中提取用户名，无则返回空字符串。"""
    addr = proxy_url.split("://", 1)[-1]
    if "@" not in addr:
        return ""
    userpass = addr.split("@", 1)[0]
    if ":" in userpass:
        return userpass.split(":", 1)[0]
    return userpass


def _extract_proxy_pass(proxy_url: str) -> str:
    """从 socks5://user:pass@host:port 中提取密码，无则返回空字符串。"""
    addr = proxy_url.split("://", 1)[-1]
    if "@" not in addr:
        return ""
    userpass = addr.split("@", 1)[0]
    if ":" in userpass:
        return userpass.split(":", 1)[1]
    return ""


# ═══════════════════════════════════════════════════════════
# 配置持久化（面板可修改）
# ═══════════════════════════════════════════════════════════

def _load_runtime_config():
    """加载面板持久化配置；自动清洗废弃键并执行版本迁移。

    - 仅接受当前 _runtime_config 中声明的键（防止旧 pipeline_* 覆盖配置回灌）
    - v1 → v2：旧版持久化的 stuck_timeout_m=1440（旧默认值）迁移为新默认 15 分钟
    - v3 → v4：旧版分设的 worker_pipeline_slots / worker_test_slots 合并为统一共享槽位池 worker_slots；
      更早的 0（旧语义=跟随 Worker 环境变量，实际默认 1）迁移为新默认 2
    """
    global _runtime_config
    if not os.path.exists(_CONFIG_FILE):
        return
    try:
        with open(_CONFIG_FILE, "r", encoding="utf-8") as f:
            saved = json.load(f)
    except Exception as e:
        logger.warning("加载 relay_config 失败: %s", e)
        return
    if not isinstance(saved, dict):
        logger.warning("relay_config 格式非法，忽略: %s", _CONFIG_FILE)
        return

    try:
        saved_version = int(saved.get("config_version", 1) or 1)
    except (TypeError, ValueError):
        saved_version = 1
    dropped = sorted(k for k in saved if k not in _runtime_config)
    migrated_timeout = False
    migrated_slots = False
    with _runtime_config_lock:
        for k, v in saved.items():
            if k in _runtime_config and k != "config_version":
                _runtime_config[k] = v
        if saved_version < _CONFIG_VERSION:
            if str(saved.get("stuck_timeout_m", "")).strip() in ("1440", "1440.0"):
                _runtime_config["stuck_timeout_m"] = STUCK_TIMEOUT_M
                migrated_timeout = True
            if saved_version < 4:
                legacy = saved.get("worker_pipeline_slots")
                if legacy is None:
                    legacy = saved.get("worker_test_slots")
                try:
                    lv = int(legacy) if legacy is not None else _DEFAULT_WORKER_SLOTS
                except (TypeError, ValueError):
                    lv = _DEFAULT_WORKER_SLOTS
                if saved_version < 3 and lv == 0:
                    lv = _DEFAULT_WORKER_SLOTS  # 旧 0=跟随环境变量（默认 1）→ 新默认 2
                _runtime_config["worker_slots"] = max(0, min(16, lv))
                migrated_slots = True
            _runtime_config["config_version"] = _CONFIG_VERSION
    if saved_version < _CONFIG_VERSION or dropped:
        logger.info(
            "relay_config 迁移: version %s→%s, 超时迁移=%s, 槽位迁移=%s, 丢弃废弃键=%s",
            saved_version,
            _CONFIG_VERSION,
            migrated_timeout,
            migrated_slots,
            dropped,
        )
        _save_runtime_config()


def _save_runtime_config():
    try:
        os.makedirs(os.path.dirname(_CONFIG_FILE) or ".", exist_ok=True)
        with _runtime_config_lock:
            data = dict(_runtime_config)
        with open(_CONFIG_FILE, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
    except Exception as e:
        logger.warning("保存 relay_config 失败: %s", e)


def _cfg(key: str, default=None):
    with _runtime_config_lock:
        return _runtime_config.get(key, default)


def _set_cfg(key: str, value):
    with _runtime_config_lock:
        _runtime_config[key] = value


_load_runtime_config()


# ═══════════════════════════════════════════════════════════
# 鉴权 — 共享密钥（X-Relay-Key）+ 面板签名 Cookie
# ═══════════════════════════════════════════════════════════

RELAY_API_KEY_ENV = os.environ.get("RELAY_API_KEY", "").strip()
_relay_key_lock = threading.Lock()
_relay_key_cache = {
    "value": RELAY_API_KEY_ENV,
    "ts": time.time() if RELAY_API_KEY_ENV else 0.0,
}


def get_relay_api_key() -> str:
    """后端 ↔ 中继 ↔ Worker 共享密钥。

    优先环境变量 RELAY_API_KEY；未设置时回退读取 global_settings.RELAY_API_KEY（缓存 30s）。
    """
    if RELAY_API_KEY_ENV:
        return RELAY_API_KEY_ENV
    now = time.time()
    with _relay_key_lock:
        if _relay_key_cache["value"] and now - _relay_key_cache["ts"] < 30:
            return _relay_key_cache["value"]
    value = ""
    try:
        value = str(_fetch_global_setting("RELAY_API_KEY") or "").strip()
    except Exception as e:
        logger.warning("[鉴权] 读取 RELAY_API_KEY 失败: %s", e)
    with _relay_key_lock:
        if value:
            _relay_key_cache["value"] = value
            _relay_key_cache["ts"] = now
        return _relay_key_cache["value"]


def relay_headers() -> dict:
    """中继主动调用 Worker 时携带的鉴权头。"""
    key = get_relay_api_key()
    return {"X-Relay-Key": key} if key else {}


def _effective_web_password() -> str:
    return str(_cfg("web_password", "") or os.environ.get("WEB_PASSWORD", "") or "")


def _cookie_secure() -> bool:
    return str(os.environ.get("COOKIE_SECURE", "")).strip().lower() in ("1", "true", "yes", "on")


def _panel_secret() -> bytes:
    base = f"{get_relay_api_key()}|{_effective_web_password()}".encode("utf-8")
    return hmac.new(b"vps-relay-panel-v1", base, hashlib.sha256).digest()


def _make_panel_token(ttl_seconds: int = 86400) -> str:
    exp = int(time.time()) + int(ttl_seconds)
    sig = hmac.new(_panel_secret(), str(exp).encode("ascii"), hashlib.sha256).hexdigest()
    return f"{exp}.{sig}"


def _verify_panel_token(token: str) -> bool:
    if not token or "." not in token:
        return False
    exp_s, _, sig = token.partition(".")
    try:
        exp = int(exp_s)
    except ValueError:
        return False
    if exp < time.time():
        return False
    expected = hmac.new(_panel_secret(), exp_s.encode("ascii"), hashlib.sha256).hexdigest()
    return hmac.compare_digest(sig, expected)


def _is_panel_authenticated() -> bool:
    return _verify_panel_token(request.cookies.get("relay_auth", ""))


# 登录失败限流（进程内）：同一 IP 5 分钟内最多失败 5 次
_LOGIN_WINDOW_S = 300
_LOGIN_MAX_FAILS = 5
_login_failures: dict[str, list[float]] = {}
_login_lock = threading.Lock()


def _login_rate_limited(ip: str) -> bool:
    now = time.time()
    with _login_lock:
        recent = [t for t in _login_failures.get(ip, []) if now - t < _LOGIN_WINDOW_S]
        if recent:
            _login_failures[ip] = recent
        else:
            _login_failures.pop(ip, None)
        return len(recent) >= _LOGIN_MAX_FAILS


def _record_login_failure(ip: str):
    with _login_lock:
        _login_failures.setdefault(ip, []).append(time.time())


def _clear_login_failures(ip: str):
    with _login_lock:
        _login_failures.pop(ip, None)


@app.before_request
def _enforce_relay_auth():
    """统一入口鉴权。

    - /health、/login 放行（健康检查 / 面板登录页）
    - 携带正确 X-Relay-Key 的后端 / Worker 请求放行
    - 浏览器面板请求需通过签名 Cookie 校验（仅限 / 与 /api/*）
    - 其余（含 /tg-api/*、/yt-api/*）一律 401
    """
    path = request.path
    if path == "/health" or path == "/login":
        return None

    provided = request.headers.get("X-Relay-Key", "")
    key = get_relay_api_key()
    if provided and key and hmac.compare_digest(provided, key):
        return None
    if provided:
        return jsonify({"ok": False, "error": "unauthorized"}), 401

    if (path == "/" or path.startswith("/api/")) and _is_panel_authenticated():
        return None
    if path == "/":
        # 交给 panel() 决定是否跳转登录页
        return None

    return jsonify({"ok": False, "error": "unauthorized"}), 401


# ═══════════════════════════════════════════════════════════
# 1. TG API 中继 — 代理转发到 api.telegram.org
# ═══════════════════════════════════════════════════════════

@app.route("/tg-api/<path:path>", methods=["GET", "POST"])
def tg_relay(path):
    """Telegram API 中继。

    HF Worker 请求 /tg-api/bot<token>/getFile?file_id=xxx
    → VPS 转发到 https://api.telegram.org/bot<token>/getFile?file_id=xxx
    → 返回结果给 HF Worker

    HF 无法直连 api.telegram.org，经 VPS 中继。
    Token 在 URL path 中，HF Worker 从 /api/pipeline-config 拉取时已获得。
    """
    target_url = f"https://api.telegram.org/{path}"

    # 转发 query string
    if request.query_string:
        target_url += "?" + request.query_string.decode()

    try:
        # 文件下载路径 /tg-api/file/bot<token>/<file_path>
        if path.startswith("file/bot"):
            resp = requests.get(target_url, timeout=120, stream=True)
            return Response(
                resp.iter_content(chunk_size=64 * 1024),
                content_type=resp.headers.get("Content-Type", "application/octet-stream"),
                status=resp.status_code,
            )

        # API 调用 (getFile 等)
        if request.method == "POST":
            data = request.get_data()
            headers = {"Content-Type": request.headers.get("Content-Type", "application/json")}
            resp = requests.post(target_url, data=data, headers=headers, timeout=60)
        else:
            resp = requests.get(target_url, timeout=60)

        return Response(resp.content, status=resp.status_code,
                        content_type=resp.headers.get("Content-Type", "application/json"))
    except requests.exceptions.ConnectionError as e:
        logger.warning("[TG中继] 连接失败: %s", e)
        return jsonify({"ok": False, "error": f"中继连接失败: {e}"}), 502
    except Exception as e:
        logger.error("[TG中继] 异常: %s", e)
        return jsonify({"ok": False, "error": str(e)}), 500


# ═══════════════════════════════════════════════════════════
# 2. YouTube OAuth 中继 — 持本地凭证代理 YouTube API
# ═══════════════════════════════════════════════════════════

# access_token 剩余有效期低于此阈值时，中继强制刷新后再分发给 Worker，
# 避免大视频上传途中 token 过期导致 401 中断。
YT_TOKEN_REFRESH_MARGIN_S = int(os.environ.get("YT_TOKEN_REFRESH_MARGIN_S", "1200"))
_YT_REFRESH_LOCKS: dict[str, threading.Lock] = {}
_YT_REFRESH_LOCKS_GUARD = threading.Lock()


def _get_yt_channel_refresh_lock(channel_name: str) -> threading.Lock:
    key = str(channel_name or "").strip()
    with _YT_REFRESH_LOCKS_GUARD:
        lock = _YT_REFRESH_LOCKS.get(key)
        if lock is None:
            lock = threading.Lock()
            _YT_REFRESH_LOCKS[key] = lock
        return lock


def _yt_expiry_remaining_seconds(credentials) -> float | None:
    """返回凭证剩余有效秒数（未知时返回 None）。"""
    expiry = getattr(credentials, "expiry", None)
    if not expiry:
        return None
    try:
        if getattr(expiry, "tzinfo", None) is not None:
            expiry = expiry.astimezone(timezone.utc).replace(tzinfo=None)
        now_utc = datetime.now(timezone.utc).replace(tzinfo=None)
        return (expiry - now_utc).total_seconds()
    except Exception:
        return None


def _load_youtube_client(channel_name: str, force_refresh: bool = False):
    """从数据库读取频道凭证并构建 YouTube 客户端（支持频道级代理）。

    force_refresh=True 或 access_token 剩余有效期不足 YT_TOKEN_REFRESH_MARGIN_S 时，
    使用 refresh_token 强制换新并回写数据库。按频道加锁避免并发重复刷新互相覆盖。
    """
    from google.oauth2.credentials import Credentials
    from google.auth.transport.requests import Request as GoogleAuthRequest
    from google_auth_httplib2 import AuthorizedHttp
    from googleapiclient.discovery import build
    import httplib2

    proxy_url = _get_channel_proxy(channel_name)
    lock = _get_yt_channel_refresh_lock(channel_name)
    with lock:
        row = _fetch_one(
            "SELECT token_json FROM public.youtube_credentials WHERE channel_name = %s LIMIT 1",
            (channel_name,),
        )
        if not row or not row.get("token_json"):
            raise RuntimeError(f"频道 {channel_name} 无 YouTube 凭证")

        token_info = row["token_json"]
        if isinstance(token_info, str):
            token_info = json.loads(token_info)

        credentials = Credentials.from_authorized_user_info(
            token_info, scopes=["https://www.googleapis.com/auth/youtube"]
        )

        remaining_s = _yt_expiry_remaining_seconds(credentials)
        near_expiry = remaining_s is not None and remaining_s <= YT_TOKEN_REFRESH_MARGIN_S
        needs_refresh = bool(force_refresh or credentials.expired or near_expiry or not credentials.token)
        if needs_refresh and credentials.refresh_token:
            reason_parts = []
            if force_refresh:
                reason_parts.append("force_refresh")
            if credentials.expired:
                reason_parts.append("expired")
            if near_expiry:
                reason_parts.append(f"remaining={int(remaining_s)}s<={YT_TOKEN_REFRESH_MARGIN_S}s")
            if not credentials.token:
                reason_parts.append("empty_token")
            logger.info(
                "[YT中继] 刷新 channel=%s access_token（原因: %s）",
                channel_name,
                ",".join(reason_parts) or "unknown",
            )
            if proxy_url:
                logger.info("🔀 频道 '%s' 刷新 Token 使用代理: %s", channel_name, proxy_url)
                _session = requests.Session()
                _session.proxies = {"http": proxy_url, "https": proxy_url}
                credentials.refresh(GoogleAuthRequest(session=_session))
            else:
                credentials.refresh(GoogleAuthRequest())
            # 回写刷新后的 token
            refreshed = json.loads(credentials.to_json())
            _execute(
                "UPDATE public.youtube_credentials SET token_json = %s, updated_at = now() WHERE channel_name = %s",
                (Jsonb(refreshed), channel_name),
            )
            logger.info(
                "[YT中继] 刷新完成 channel=%s 新剩余有效期=%ss",
                channel_name,
                int(_yt_expiry_remaining_seconds(credentials) or 0),
            )
        elif needs_refresh:
            logger.warning(
                "[YT中继] 频道 '%s' token 需刷新但缺少 refresh_token（force=%s remaining=%s）",
                channel_name,
                force_refresh,
                remaining_s,
            )

    if proxy_url:
        if httplib2.socks is None:
            raise RuntimeError(f"频道 '{channel_name}' 配置了代理 {proxy_url} 但 PySocks 未安装，无法使用代理。请安装 PySocks (pip install PySocks)")
        logger.info("🔀 频道 '%s' YouTube 客户端使用代理: %s", channel_name, proxy_url)
        proxy_info = httplib2.ProxyInfo(
            proxy_type=httplib2.socks.PROXY_TYPE_SOCKS5,
            proxy_host=_extract_proxy_host(proxy_url),
            proxy_port=_extract_proxy_port(proxy_url),
            proxy_user=_extract_proxy_user(proxy_url),
            proxy_pass=_extract_proxy_pass(proxy_url),
        )
        http = httplib2.Http(proxy_info=proxy_info)
        http.follow_redirects = False
        authorized_http = AuthorizedHttp(credentials, http=http)
        return build("youtube", "v3", http=authorized_http, cache_discovery=False)

    return build("youtube", "v3", credentials=credentials, cache_discovery=False)


# ═══════════════════════════════════════════════════════════
# YouTube 中继辅助：排期事实收集 + 播放列表同步
# 排期算法复用共享模块 pipeline/youtube_schedule.py（镜像内 /app/youtube_schedule.py）
# ═══════════════════════════════════════════════════════════

try:
    _YT_SCHEDULE_TZ = ZoneInfo("Asia/Shanghai")
except Exception:
    _YT_SCHEDULE_TZ = timezone(timedelta(hours=8))

# 共享排期算法（与本机 pipeline/youtube.py 同一份实现；镜像内位于 /app/youtube_schedule.py）
try:
    from youtube_schedule import resolve_publish_schedule as _yt_resolve_publish_schedule_shared
except ImportError:  # 直接从源码目录运行时回退到 pipeline 包
    _pipeline_dir = os.path.join(
        os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))), "pipeline"
    )
    if _pipeline_dir not in _sys.path:
        _sys.path.insert(0, _pipeline_dir)
    from youtube_schedule import resolve_publish_schedule as _yt_resolve_publish_schedule_shared

def _yt_parse_datetime(value):
    """解析 YouTube API 日期时间为 UTC datetime。"""
    text = str(value or "").strip()
    if not text:
        return None
    try:
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        parsed = datetime.fromisoformat(text)
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed.astimezone(timezone.utc)
    except Exception:
        return None


def _yt_get_uploads_playlist_id(youtube):
    """获取当前频道 uploads 播放列表 ID。"""
    response = youtube.channels().list(part="contentDetails", mine=True, maxResults=1).execute()
    items = response.get("items", [])
    if not items:
        raise RuntimeError("无法读取当前 YouTube 频道信息")
    uploads_id = (
        ((items[0].get("contentDetails") or {}).get("relatedPlaylists") or {}).get("uploads") or ""
    ).strip()
    if not uploads_id:
        raise RuntimeError("当前 YouTube 频道未返回 uploads playlist ID")
    return uploads_id


def _yt_list_upload_video_ids(youtube, uploads_playlist_id, max_videos=100):
    """列出频道上传视频 ID（最多 max_videos 个）。"""
    video_ids = []
    page_token = None
    while True:
        response = youtube.playlistItems().list(
            part="contentDetails", playlistId=uploads_playlist_id, maxResults=50, pageToken=page_token,
        ).execute()
        for item in response.get("items", []):
            vid = str(((item.get("contentDetails") or {}).get("videoId") or "")).strip()
            if vid:
                video_ids.append(vid)
                if len(video_ids) >= max_videos:
                    return video_ids[:max_videos]
        page_token = response.get("nextPageToken")
        if not page_token:
            break
    return video_ids


def _yt_fetch_video_status_rows(youtube, video_ids):
    """批量查询视频状态行（分片 50）。"""
    rows = []
    for i in range(0, len(video_ids), 50):
        chunk = video_ids[i:i + 50]
        response = youtube.videos().list(part="snippet,status", id=",".join(chunk)).execute()
        rows.extend(response.get("items", []))
    return rows


def _yt_get_effective_published_at_utc(video_row, now_utc):
    """获取已生效的发布时间（过去或刚发布）。"""
    status_publish_at = _yt_parse_datetime((video_row.get("status") or {}).get("publishAt"))
    if status_publish_at is not None:
        if status_publish_at <= now_utc:
            return status_publish_at
        return None
    return _yt_parse_datetime((video_row.get("snippet") or {}).get("publishedAt"))


def _yt_get_future_scheduled_publish_at_utc(video_row, now_utc):
    """获取未来的定时发布时间。"""
    status_publish_at = _yt_parse_datetime((video_row.get("status") or {}).get("publishAt"))
    if status_publish_at is not None and status_publish_at > now_utc:
        return status_publish_at
    return None


def _yt_collect_schedule_facts(youtube, now_utc):
    """收集频道发布排期事实：已发布/未来定时的按本地日期计数。"""
    uploads_playlist_id = _yt_get_uploads_playlist_id(youtube)
    video_ids = _yt_list_upload_video_ids(youtube, uploads_playlist_id)
    if not video_ids:
        return {
            "published_count_by_local_date": {},
            "future_count_by_local_date": {},
            "future_publish_times_by_local_date": {},
            "latest_future_publish_at": None,
            "video_count": 0,
        }

    rows = _yt_fetch_video_status_rows(youtube, video_ids)
    published_count = {}
    future_count = {}
    future_times = {}
    latest_future = None

    for row in rows:
        published_at = _yt_get_effective_published_at_utc(row, now_utc)
        if published_at is not None:
            local_day = published_at.astimezone(_YT_SCHEDULE_TZ).date().isoformat()
            published_count[local_day] = published_count.get(local_day, 0) + 1

        future_publish_at = _yt_get_future_scheduled_publish_at_utc(row, now_utc)
        if future_publish_at is not None:
            if latest_future is None or future_publish_at > latest_future:
                latest_future = future_publish_at
            local_publish = future_publish_at.astimezone(_YT_SCHEDULE_TZ).replace(microsecond=0)
            local_day = local_publish.date().isoformat()
            future_count[local_day] = future_count.get(local_day, 0) + 1
            future_times.setdefault(local_day, []).append(local_publish)

    for day, items in future_times.items():
        future_times[day] = sorted(items)

    return {
        "published_count_by_local_date": published_count,
        "future_count_by_local_date": future_count,
        "future_publish_times_by_local_date": future_times,
        "latest_future_publish_at": latest_future,
        "video_count": len(rows),
    }


def _yt_get_daily_publish_limit(channel: str, request_value=None) -> int:
    """解析 YouTube 每日发布上限：请求参数（Worker 按频道配置传入）> 频道配置 > 全局设置 > 3。

    与后端 build_runtime_config 的优先级保持一致，中继不再维护独立副本。
    """
    candidates = [request_value]
    if channel:
        try:
            row = _fetch_one(
                "SELECT setting_value FROM public.channel_runtime_settings "
                "WHERE channel_name = %s AND setting_key = 'YOUTUBE_DAILY_PUBLISH_LIMIT'",
                (channel,),
            )
            if row:
                candidates.append(row.get("setting_value"))
        except Exception:
            pass
        try:
            ch_config = _fetch_channel_config(channel)
            candidates.append(ch_config.get("YOUTUBE_DAILY_PUBLISH_LIMIT"))
        except Exception:
            pass
    try:
        candidates.append(_fetch_global_setting("YOUTUBE_DAILY_PUBLISH_LIMIT"))
    except Exception:
        pass
    for value in candidates:
        if value is None or str(value).strip() == "":
            continue
        try:
            return max(1, int(value))
        except (TypeError, ValueError):
            continue
    return 3


def _yt_resolve_publish_schedule(youtube, privacy_status="unlisted", schedule_after_hours=0,
                                 daily_limit=3):
    """YouTube 排期决策：收集频道事实后交由共享算法计算（与 pipeline/youtube.py 同一份实现）。"""
    normalized = str(privacy_status or "unlisted").strip().lower()
    if normalized != "schedule":
        return {"publish_at": "", "schedule_reason": ""}

    hours = max(1, int(schedule_after_hours or 0))
    now_utc = datetime.now(timezone.utc)
    facts = _yt_collect_schedule_facts(youtube, now_utc)
    result = _yt_resolve_publish_schedule_shared(
        facts,
        privacy_status=normalized,
        schedule_after_hours=hours,
        daily_limit=daily_limit,
        tz=_YT_SCHEDULE_TZ,
        now_utc=now_utc,
        logger=logger,
    )
    return {
        "publish_at": result.get("publish_at", ""),
        "schedule_reason": result.get("schedule_reason", ""),
    }


# ── 播放列表同步辅助 ──

def _yt_normalize_playlist_privacy(privacy_status="public"):
    normalized = str(privacy_status or "public").strip().lower()
    if normalized not in {"private", "unlisted", "public"}:
        normalized = "public"
    return normalized


def _yt_is_playlist_not_found_error(error):
    if not isinstance(error, HttpError):
        return False
    status_code = getattr(getattr(error, "resp", None), "status", None)
    raw_text = str(error)
    if "playlistNotFound" in raw_text:
        return True
    try:
        content = getattr(error, "content", b"")
        if isinstance(content, bytes):
            payload = json.loads(content.decode("utf-8", errors="ignore"))
        elif isinstance(content, str):
            payload = json.loads(content)
        else:
            payload = {}
        reasons = [
            str(item.get("reason") or "").strip()
            for item in ((payload.get("error") or {}).get("errors") or [])
            if isinstance(item, dict)
        ]
        if "playlistNotFound" in reasons:
            return True
    except Exception:
        pass
    return status_code == 404 and "playlistId" in raw_text


def _yt_execute(request_obj, op_name="youtube request", retries=5):
    """执行 YouTube API 请求，带瞬时错误重试（复刻 podcast._podcast_execute_youtube_request）。"""
    last_error = None
    for attempt in range(max(1, retries)):
        try:
            return request_obj.execute()
        except HttpError as e:
            last_error = e
            if attempt >= retries - 1:
                raise
            status_code = getattr(getattr(e, "resp", None), "status", None)
            raw = getattr(e, "content", b"") or b""
            payload_text = raw.decode("utf-8", errors="ignore") if isinstance(raw, bytes) else str(raw)
            retryable_tokens = (
                "serviceUnavailable", "backendError", "internalError",
                "rateLimitExceeded", "userRateLimitExceeded", "quotaExceeded",
            )
            if status_code not in {408, 409, 429, 500, 502, 503, 504} and not any(tok in payload_text for tok in retryable_tokens):
                raise
            sleep_s = max(1.0, 3.0 * (2 ** attempt))
            logger.warning("[YT中继] %s 瞬时错误(status=%s)，%ds 后重试 (%d/%d)", op_name, status_code, sleep_s, attempt + 1, retries)
            time.sleep(sleep_s)
        except Exception as e:
            last_error = e
            if attempt >= retries - 1:
                raise
            text = str(e).lower()
            retryable_tokens = (
                "timeout", "timed out", "temporarily unavailable", "connection reset",
                "connection aborted", "connection broken", "service unavailable",
                "bad gateway", "internal error",
            )
            if not any(tok in text for tok in retryable_tokens):
                raise
            sleep_s = max(1.0, 3.0 * (2 ** attempt))
            logger.warning("[YT中继] %s 瞬时请求错误，%ds 后重试 (%d/%d): %s", op_name, sleep_s, attempt + 1, retries, str(e)[:200])
            time.sleep(sleep_s)
    if last_error is not None:
        raise last_error
    raise RuntimeError(f"{op_name} failed without response")


def _yt_list_owned_playlists(youtube):
    playlists = []
    page_token = None
    while True:
        response = _yt_execute(
            youtube.playlists().list(part="snippet,status", mine=True, maxResults=50, pageToken=page_token),
            op_name="playlists.list:mine",
        )
        for item in response.get("items", []):
            snippet = item.get("snippet") or {}
            status = item.get("status") or {}
            pid = str(item.get("id") or "").strip()
            playlists.append({
                "playlist_id": pid,
                "playlist_url": f"https://www.youtube.com/playlist?list={pid}" if pid else "",
                "title": str(snippet.get("title") or "").strip(),
                "description": str(snippet.get("description") or ""),
                "privacy_status": _yt_normalize_playlist_privacy(status.get("privacyStatus") or "public"),
            })
        page_token = response.get("nextPageToken")
        if not page_token:
            break
    return playlists


def _yt_list_playlist_items(youtube, playlist_id):
    items = []
    page_token = None
    not_found_retry = 0
    max_not_found_retries = 6
    while True:
        try:
            response = _yt_execute(
                youtube.playlistItems().list(part="snippet,contentDetails", playlistId=playlist_id, maxResults=50, pageToken=page_token),
                op_name=f"playlistItems.list:{playlist_id}",
            )
        except HttpError as e:
            if _yt_is_playlist_not_found_error(e) and not_found_retry < max_not_found_retries:
                not_found_retry += 1
                wait_s = min(12, 2 + not_found_retry)
                logger.warning("[YT中继] 播放列表 %s 暂不可读，%ds 后重试 (%d/%d)", playlist_id, wait_s, not_found_retry, max_not_found_retries)
                time.sleep(wait_s)
                page_token = None
                items = []
                continue
            raise
        for item in response.get("items", []):
            snippet = item.get("snippet") or {}
            content = item.get("contentDetails") or {}
            resource = snippet.get("resourceId") or {}
            vid = str(resource.get("videoId") or content.get("videoId") or "").strip()
            items.append({
                "playlist_item_id": str(item.get("id") or "").strip(),
                "video_id": vid,
                "position": int(snippet.get("position") or 0),
            })
        page_token = response.get("nextPageToken")
        if not page_token:
            break
    return items


def _yt_create_or_update_playlist(youtube, title, description="", privacy_status="public", playlist_id=""):
    normalized = _yt_normalize_playlist_privacy(privacy_status)
    body = {
        "snippet": {
            "title": str(title or "")[:150],
            "description": str(description or "")[:5000],
            "defaultLanguage": "zh-CN",
        },
        "status": {"privacyStatus": normalized},
    }
    if playlist_id:
        body["id"] = playlist_id
        response = _yt_execute(
            youtube.playlists().update(part="snippet,status", body=body),
            op_name=f"playlists.update:{playlist_id}",
        )
    else:
        response = _yt_execute(
            youtube.playlists().insert(part="snippet,status", body=body),
            op_name=f"playlists.insert:{str(title or '')[:48]}",
        )
    final_id = str(response.get("id") or "").strip()
    return {
        "playlist_id": final_id,
        "playlist_url": f"https://www.youtube.com/playlist?list={final_id}" if final_id else "",
        "title": body["snippet"]["title"],
        "description": body["snippet"]["description"],
        "privacy_status": normalized,
    }


def _yt_find_matching_playlist(youtube, title, ordered_video_ids=None, privacy_status="public"):
    """匹配已有播放列表（标题完全一致 + 内容/隐私优先）。"""
    normalized_title = str(title or "").strip()
    desired = [str(v).strip() for v in (ordered_video_ids or []) if str(v).strip()]
    normalized_privacy = _yt_normalize_playlist_privacy(privacy_status)
    if not normalized_title:
        return {}

    title_matches = []
    for playlist in _yt_list_owned_playlists(youtube):
        if str(playlist.get("title") or "").strip() == normalized_title:
            title_matches.append(playlist)
    if not title_matches:
        return {}

    exact_match = {}
    privacy_match = {}
    for playlist in title_matches:
        pid = str(playlist.get("playlist_id") or "").strip()
        if not pid:
            continue
        if desired:
            try:
                items = _yt_list_playlist_items(youtube, pid)
            except Exception:
                items = []
            existing = [str(it.get("video_id") or "").strip() for it in items if str(it.get("video_id") or "").strip()]
            if existing == desired:
                exact_match = playlist
                if str(playlist.get("privacy_status") or "").lower() == normalized_privacy:
                    return playlist
        if not privacy_match and str(playlist.get("privacy_status") or "").lower() == normalized_privacy:
            privacy_match = playlist

    if exact_match:
        return exact_match
    if privacy_match:
        return privacy_match
    return title_matches[0]


def _yt_wait_for_live_video_rows(youtube, video_ids, max_attempts=3):
    """等待上传的视频可读，返回 (rows_by_id, missing_ids)。"""
    ordered = []
    seen = set()
    for v in video_ids or []:
        vid = str(v).strip()
        if vid and vid not in seen:
            seen.add(vid)
            ordered.append(vid)
    if not ordered:
        return {}, []

    rows_by_id = {}
    missing = list(ordered)
    for attempt in range(1, max(1, max_attempts) + 1):
        rows_by_id = {}
        for chunk_start in range(0, len(ordered), 50):
            chunk = ordered[chunk_start:chunk_start + 50]
            response = youtube.videos().list(part="status", id=",".join(chunk)).execute()
            for row in response.get("items", []):
                vid = str(row.get("id") or "").strip()
                if vid:
                    rows_by_id[vid] = row
        missing = [v for v in ordered if v not in rows_by_id]
        if not missing or attempt >= max_attempts:
            break
        time.sleep(min(10, 1 + attempt))
    return rows_by_id, missing


def _yt_sync_playlist(youtube, title, description, ordered_video_ids, privacy_status="public", playlist_id=""):
    """完整的播放列表同步逻辑（复刻 pipeline/youtube.py sync_youtube_playlist 直连模式）。

    流程：等待视频可读 → 匹配/创建播放列表 → 删除多余项 → 插入缺失项 → 重排序。
    """
    ordered_video_ids = [str(v).strip() for v in ordered_video_ids if str(v).strip()]
    normalized_privacy = _yt_normalize_playlist_privacy(privacy_status)

    result = {
        "playlist_id": str(playlist_id or ""),
        "playlist_url": f"https://www.youtube.com/playlist?list={playlist_id}" if playlist_id else "",
        "title": str(title or "")[:150],
        "description": str(description or "")[:5000],
        "privacy_status": normalized_privacy,
        "success": False,
        "error": "",
    }

    # 等待视频可读
    _rows, missing = _yt_wait_for_live_video_rows(youtube, ordered_video_ids, max_attempts=3)
    if missing:
        result["error"] = "One or more uploaded YouTube videos are no longer accessible: " + ",".join(missing)
        logger.error("[YT中继] 播放列表同步失败，部分视频不可读: %s", ",".join(missing))
        return result

    original_playlist_id = str(playlist_id or "").strip()
    # 无 playlist_id 时尝试匹配已有播放列表
    if not original_playlist_id:
        recovered = _yt_find_matching_playlist(youtube, title=title, ordered_video_ids=ordered_video_ids, privacy_status=privacy_status)
        recovered_id = str(recovered.get("playlist_id") or "").strip() if isinstance(recovered, dict) else ""
        if recovered_id:
            playlist_id = recovered_id
            result.update(recovered)
            logger.info("[YT中继] 匹配到已有播放列表: %s title=%s", recovered_id, str(title or "")[:60])

    desired_set = set(ordered_video_ids)
    for attempt in range(2):
        try:
            result = _yt_create_or_update_playlist(youtube, title=title, description=description, privacy_status=privacy_status, playlist_id=playlist_id)
            playlist_id = result["playlist_id"]
            result["privacy_status"] = normalized_privacy
            result["success"] = False
            result["error"] = ""

            existing_items = _yt_list_playlist_items(youtube, playlist_id)
            grouped = {}
            for item in existing_items:
                grouped.setdefault(item["video_id"], []).append(item)

            for vid, items in grouped.items():
                items.sort(key=lambda x: x["position"])
                to_delete = []
                if vid not in desired_set:
                    to_delete = items
                elif len(items) > 1:
                    to_delete = items[1:]
                for item in to_delete:
                    if item.get("playlist_item_id"):
                        _yt_execute(
                            youtube.playlistItems().delete(id=item["playlist_item_id"]),
                            op_name=f"playlistItems.delete:{item['playlist_item_id']}",
                        )

            existing_items = _yt_list_playlist_items(youtube, playlist_id)
            existing_ids = {item["video_id"] for item in existing_items}
            for vid in ordered_video_ids:
                if vid not in existing_ids:
                    _yt_execute(
                        youtube.playlistItems().insert(part="snippet", body={"snippet": {"playlistId": playlist_id, "resourceId": {"kind": "youtube#video", "videoId": vid}}}),
                        op_name=f"playlistItems.insert:{playlist_id}:{vid}",
                    )

            latest_items = _yt_list_playlist_items(youtube, playlist_id)
            item_map = {}
            for item in latest_items:
                if item["video_id"] in desired_set and item["video_id"] not in item_map:
                    item_map[item["video_id"]] = item

            for position, vid in enumerate(ordered_video_ids):
                item = item_map.get(vid)
                if not item:
                    continue
                if int(item.get("position", -1)) != position:
                    _yt_execute(
                        youtube.playlistItems().update(part="snippet", body={"id": item["playlist_item_id"], "snippet": {"playlistId": playlist_id, "resourceId": {"kind": "youtube#video", "videoId": vid}, "position": int(position)}}),
                        op_name=f"playlistItems.update:{playlist_id}:{vid}",
                    )

            latest_items = _yt_list_playlist_items(youtube, playlist_id)
            final_map = {}
            for item in latest_items:
                if item["video_id"] in desired_set and item["video_id"] not in final_map:
                    final_map[item["video_id"]] = item["playlist_item_id"]

            result["video_ids"] = ordered_video_ids
            result["playlist_item_map"] = final_map
            result["success"] = True
            logger.info("[YT中继] 播放列表同步成功: playlist_id=%s videos=%d", playlist_id, len(ordered_video_ids))
            return result
        except HttpError as e:
            if original_playlist_id and attempt == 0 and _yt_is_playlist_not_found_error(e):
                logger.warning("[YT中继] 旧 playlist_id=%s 已失效，重建播放列表", original_playlist_id)
                playlist_id = ""
                result["playlist_id"] = ""
                result["playlist_url"] = ""
                continue
            result["error"] = str(e)
            logger.error("[YT中继] 播放列表同步失败: %s", e)
            return result
        except Exception as e:
            result["error"] = str(e)
            logger.error("[YT中继] 播放列表同步失败: %s", e)
            return result

    return result


@app.route("/yt-api/<channel>/<action>", methods=["GET", "POST"])
def yt_relay(channel, action):
    """YouTube OAuth 中继。

    VPS 持 refresh_token，为 HF Worker 分发短期 access_token + 排期决策：
    - GET  /yt-api/<channel>/token          获取 access_token + 排期决策（HF Worker 直连 YouTube 上传）
    - GET  /yt-api/<channel>/info            获取频道信息（上传测试用）
    - POST /yt-api/<channel>/playlist-sync   同步播放列表（轻量元数据，VPS 代行）
    """
    force_refresh = str(request.args.get("force_refresh", "")).strip().lower() in {"1", "true", "yes", "on"}
    try:
        youtube = _load_youtube_client(channel, force_refresh=force_refresh)
    except Exception as e:
        logger.error("[YT中继] 凭证加载失败: %s", e)
        return jsonify({"success": False, "error": str(e)}), 500

    if action == "token":
        return _yt_relay_token(youtube, channel)
    elif action == "info":
        return _yt_relay_info(youtube, channel)
    elif action == "playlist-sync":
        return _yt_relay_playlist_sync(youtube, channel)
    else:
        return jsonify({"success": False, "error": f"未知 action: {action}"}), 400


def _yt_relay_token(youtube, channel):
    """分发 access_token + 排期决策给 HF Worker。

    VPS 持 refresh_token，刷新后返回短期 access_token（1小时有效期）。
    HF Worker 拿 token 直连 YouTube Data API 上传大文件，不经 VPS 中转。

    返回:
      access_token: 短期访问令牌
      token_expiry: 过期时间（ISO8601）
      channel_id: 频道 ID
      channel_title: 频道标题
      publish_at: 排期时间（schedule 模式下）
      schedule_reason: 排期原因
    """
    try:
        # 提取 access_token（_load_youtube_client 已确保刷新）
        creds = youtube._http.credentials  # type: ignore
        access_token = creds.token
        expiry = creds.expiry
        expiry_str = expiry.isoformat() if expiry else ""
        remaining_s = _yt_expiry_remaining_seconds(creds)
        if remaining_s is not None and remaining_s <= 120:
            logger.warning(
                "[YT中继] 警告: channel=%s 分发 token 剩余有效期仅 %ds（force_refresh=%s）",
                channel,
                int(remaining_s),
                request.args.get("force_refresh", ""),
            )

        # 频道信息
        resp = youtube.channels().list(part="snippet", mine=True, maxResults=1).execute()
        items = resp.get("items", [])
        channel_id = items[0]["id"] if items else ""
        channel_title = (items[0].get("snippet", {}) or {}).get("title", "") if items else ""

        # 排期决策（VPS 有 YouTube 客户端，直接扫描频道已有视频）
        # schedule=0 用于上传中途刷新 token：只需新 token，不需要重新扫描频道/重算排期
        privacy_status = request.args.get("privacy_status", "schedule")
        schedule_after_hours = int(request.args.get("schedule_after_hours", "0") or "0")
        schedule_enabled = str(request.args.get("schedule", "1")).strip().lower() not in {"0", "false", "no", "off"}
        publish_at = ""
        schedule_reason = ""

        normalized_privacy = str(privacy_status or "unlisted").strip().lower()
        if normalized_privacy == "schedule" and schedule_enabled:
            daily_limit = _yt_get_daily_publish_limit(
                channel, request.args.get("daily_publish_limit", ""),
            )
            schedule_info = _yt_resolve_publish_schedule(
                youtube, privacy_status=normalized_privacy, schedule_after_hours=schedule_after_hours,
                daily_limit=daily_limit,
            )
            publish_at = schedule_info.get("publish_at", "")
            schedule_reason = schedule_info.get("schedule_reason", "")
            logger.info("[YT中继] token 分发 + 排期: publish_at=%s reason=%s", publish_at, schedule_reason)

        result = {
            "success": True,
            "access_token": access_token,
            "token_expiry": expiry_str,
            "token_remaining_seconds": int(remaining_s) if remaining_s is not None else None,
            "channel_id": channel_id,
            "channel_title": channel_title,
            "publish_at": publish_at,
            "schedule_reason": schedule_reason,
        }
        logger.info(
            "[YT中继] token 分发成功: channel=%s expiry=%s remaining=%ss",
            channel,
            expiry_str,
            int(remaining_s) if remaining_s is not None else "unknown",
        )
        return jsonify(result)

    except Exception as e:
        logger.error("[YT中继] token 分发失败: %s", e)
        return jsonify({"success": False, "error": str(e)}), 500


def _yt_relay_info(youtube, channel):
    """获取频道信息（上传测试用）。"""
    try:
        resp = youtube.channels().list(part="snippet,contentDetails", mine=True, maxResults=1).execute()
        items = resp.get("items", [])
        if not items:
            return jsonify({"success": False, "error": "未找到频道信息"}), 404
        item = items[0]
        return jsonify({
            "success": True,
            "channel_name": channel,
            "channel_id": item.get("id", ""),
            "title": ((item.get("snippet") or {}).get("title") or ""),
            "uploads_playlist_id": ((item.get("contentDetails") or {}).get("relatedPlaylists") or {}).get("uploads", ""),
        })
    except Exception as e:
        return jsonify({"success": False, "error": str(e)}), 500


def _yt_relay_playlist_sync(youtube, channel):
    """接收 HF Worker 发来的播放列表同步请求，代理执行完整同步逻辑。

    HF Worker POST JSON: {title, description, ordered_video_ids, privacy_status, playlist_id}
    VPS 持本地凭证执行：创建/更新播放列表 → 删除多余项 → 插入缺失项 → 重排序。
    """
    data = request.get_json(silent=True) or {}
    title = str(data.get("title", ""))[:150]
    description = str(data.get("description", ""))[:5000]
    ordered_video_ids = [str(v).strip() for v in (data.get("ordered_video_ids") or []) if str(v).strip()]
    privacy_status = str(data.get("privacy_status", "public") or "public")
    playlist_id = str(data.get("playlist_id", "") or "")

    if not ordered_video_ids:
        return jsonify({
            "playlist_id": playlist_id,
            "playlist_url": f"https://www.youtube.com/playlist?list={playlist_id}" if playlist_id else "",
            "title": title,
            "description": description,
            "privacy_status": _yt_normalize_playlist_privacy(privacy_status),
            "success": False,
            "error": "缺少 ordered_video_ids",
        }), 400

    logger.info("[YT中继] 播放列表同步: channel=%s title=%s videos=%d playlist_id=%s", channel, title[:60], len(ordered_video_ids), playlist_id or "(新建)")
    result = _yt_sync_playlist(
        youtube,
        title=title,
        description=description,
        ordered_video_ids=ordered_video_ids,
        privacy_status=privacy_status,
        playlist_id=playlist_id,
    )
    return jsonify(result)


# ═══════════════════════════════════════════════════════════
# 3. 配置/密钥分发 — 凭证不落地 HF
# ═══════════════════════════════════════════════════════════

@app.route("/api/pipeline-config", methods=["GET"])
def pipeline_config():
    """分发流水线运行配置（HF Worker 拉取）。

    HF Worker 启动/认领任务前调用，获取 TG_BOT_TOKEN / AI_API_KEY 等。
    凭证不存储在 HF Space，动态拉取。
    """
    channel = request.args.get("channel", "")
    relay_base = request.host_url.rstrip("/")

    # 基础配置：中继地址 + 数据库 + 输出路径
    config = {
        "TELEGRAM_API_BASE": f"{relay_base}/tg-api",
        "YOUTUBE_OAUTH_BASE": f"{relay_base}/yt-api",
        "POSTGRES_DSN": POSTGRES_DSN,
        "OUTPUT_ROOT": "/tmp/output",
        "YOUTUBE_CHANNEL_NAME": channel,
        "RELAY_API_KEY": get_relay_api_key(),
    }

    # 从 global_settings 读取全部全局共享配置（与后端 build_runtime_config 逻辑一致）
    # 类型转换由共享注册表 pipeline/config_registry.py 统一处理（不再手抄键集合）
    for row in _fetch_all("SELECT setting_key, setting_value FROM public.global_settings"):
        key = row["setting_key"]
        val = row["setting_value"]
        if val is None:
            continue
        config[key] = _coerce_config_value(key, val)

    # 合并频道级配置（从 channel_runtime_settings + channel_configs）
    if channel:
        try:
            rows = _fetch_all(
                "SELECT setting_key, setting_value FROM public.channel_runtime_settings WHERE channel_name = %s",
                (channel,),
            )
            for row in rows:
                key = row["setting_key"]
                val = row["setting_value"]
                if val is None:
                    continue
                # channel_runtime_settings 存储为字符串，需与 global_settings 一样做类型转换
                config[key] = _coerce_config_value(key, val)
        except Exception:
            pass

        try:
            row = _fetch_one(
                "SELECT config_json FROM public.channel_configs WHERE channel_name = %s",
                (channel,),
            )
            if row and row.get("config_json"):
                ch_config = row["config_json"]
                if isinstance(ch_config, str):
                    ch_config = json.loads(ch_config)
                if isinstance(ch_config, dict):
                    config.update(ch_config)
        except Exception:
            pass

    # 敏感字段标记（仅供 Worker 日志脱敏参考）
    return jsonify(config)


@app.route("/api/worker-slots", methods=["GET"])
def worker_slots():
    """分发 Worker 槽位上限配置（HF Worker 定时拉取，动态调整并发槽位）。

    流水线与测试共享统一槽位池；slots=0 表示「不限制」（无并发上限），1~16 表示明确上限。
    pipeline_slots / test_slots 为旧版 Worker 兼容字段（同值）。
    """
    slots = _clamp_slots(_cfg("worker_slots", _DEFAULT_WORKER_SLOTS))
    return jsonify({
        "slots": slots,
        "pipeline_slots": slots,
        "test_slots": slots,
    })


@app.route("/api/worker-urls", methods=["GET"])
def worker_urls():
    """分发 Worker 地址列表（后端测试转发层读取，作为唯一数据源，避免两处维护）。"""
    return jsonify({"worker_urls": list(_cfg("worker_urls") or [])})


@app.route("/api/test-config", methods=["GET"])
def test_config():
    """分发测试实验配置（测试 Worker 拉取）。"""
    relay_base = request.host_url.rstrip("/")
    return jsonify({
        "TELEGRAM_API_BASE": f"{relay_base}/tg-api",
        "YOUTUBE_OAUTH_BASE": f"{relay_base}/yt-api",
        "RELAY_API_KEY": get_relay_api_key(),
        "TG_BOT_TOKEN": _fetch_global_setting("TG_BOT_TOKEN"),
        "AI_API_BASE_URL": _fetch_global_setting("AI_API_BASE_URL"),
        "AI_API_KEY": _fetch_global_setting("AI_API_KEY"),
        "AI_PROVIDERS": _fetch_global_setting("AI_PROVIDERS"),
        "AI_TEXT_CHAIN": _fetch_global_setting("AI_TEXT_CHAIN"),
        "AI_IMAGE_CHAIN": _fetch_global_setting("AI_IMAGE_CHAIN"),
        "AI_TEXT_MODEL": _fetch_global_setting("AI_TEXT_MODEL"),
        "AI_TEXT_MODEL_FALLBACK": _fetch_global_setting("AI_TEXT_MODEL_FALLBACK"),
        "AI_IMAGE_MODEL": _fetch_global_setting("AI_IMAGE_MODEL"),
        "AI_CONNECT_TIMEOUT": _fetch_global_setting("AI_CONNECT_TIMEOUT"),
        "AI_TEXT_TIMEOUT": _fetch_global_setting("AI_TEXT_TIMEOUT"),
        "AI_IMAGE_TIMEOUT": _fetch_global_setting("AI_IMAGE_TIMEOUT"),
        "AI_MAX_RETRIES": _fetch_global_setting("AI_MAX_RETRIES"),
        "POSTGRES_DSN": POSTGRES_DSN,
    })


# ═══════════════════════════════════════════════════════════
# 4. 结果回调 — 接收 Worker 完成通知
# ═══════════════════════════════════════════════════════════

@app.route("/api/callback", methods=["POST"])
def result_callback():
    """接收 Worker 完成通知。

    Worker 处理完一个任务后 POST 回调：
    {job_id, status, worker_id, result, error_message, duration_seconds}
    """
    data = request.get_json(silent=True) or {}
    job_id = data.get("job_id")
    status = data.get("status", "done")
    worker_id = data.get("worker_id", "")
    result = data.get("result", {})
    error_message = data.get("error_message", "")
    duration_seconds = int(data.get("duration_seconds", 0) or 0)

    if not job_id:
        return jsonify({"ok": False, "error": "缺少 job_id"}), 400
    if status not in ("done", "failed"):
        # Worker 已直接把任务回队（pending），状态由 Worker 写库为权威，这里不做终态写入
        logger.info("[回调] job=%s status=%s 非终态，忽略", job_id, status)
        return jsonify({"ok": True, "ignored": True})

    try:
        # 更新 hf_jobs —— 栅栏写：仅当任务仍处于 processing 且归属该 Worker 时才写。
        # Worker 直接写库为权威路径，此处仅作 Worker 写库失败时的兜底；
        # 带栅栏可避免任务被超时重置（甚至被其他 Worker 接管）后，迟到的回调覆盖新状态。
        updated_rows = _execute(
            """UPDATE public.hf_jobs
               SET status = %s, result = %s, error_message = %s, finished_at = now()
               WHERE job_id = %s
                 AND status = 'processing'
                 AND (%s = '' OR worker_id = %s)""",
            (status, Jsonb(result) if result else None, error_message, job_id, worker_id, worker_id),
        )
        if not updated_rows:
            logger.info("[回调] job=%s 已非本 Worker 的 processing（可能已终态或被重新入队），跳过 hf_jobs 写入", job_id)

        # 更新 books.status（仅对真正完成的流水线任务写入，作为 Worker 写入失败时的安全网）
        # 注意：不修改 book_status，它只反映 TG 章节状态（所有章节已DF降噪并上传TG），与 YouTube 上传无关
        result_incomplete = isinstance(result, dict) and (
            bool(result.get("pending_resume"))
            or result.get("success") is False
        )
        if status == "done" and result and not result_incomplete:
            job = _fetch_one("SELECT book_id, channel_name FROM public.hf_jobs WHERE job_id = %s", (job_id,))
            if job and job.get("book_id"):
                book_id = job["book_id"]
                channel_name = job.get("channel_name", "")

                # 安全网：确保 PROJECT_FLAG 写入 books.status（防重复处理）
                # Worker 端已调用 _finalize_project_flag，这里作为兜底
                # 单条 UPDATE 原子完成“已存在判断 + 追加”，避免并发丢更新
                ch_config = _fetch_channel_config(channel_name)
                project_flag = str(ch_config.get("PROJECT_FLAG", "") or "").strip()
                if not project_flag:
                    project_flag = channel_name  # 回退为频道名

                if project_flag:
                    updated = _fetch_one(
                        """UPDATE public.books
                              SET status = CASE WHEN status IS NULL OR btrim(status) = ''
                                                THEN %s ELSE status || ',' || %s END,
                                  updated_at = now()
                            WHERE book_id = %s
                              AND (status IS NULL OR btrim(status) = ''
                                   OR position(',' || %s || ',' in ',' || status || ',') = 0)
                        RETURNING status""",
                        (project_flag, project_flag, book_id, project_flag),
                    )
                    if updated:
                        logger.info("[回调] 安全网写入 PROJECT_FLAG='%s' → books.status='%s' book=%s", project_flag, updated.get("status"), book_id)

        # 更新 Worker 业绩统计
        if worker_id:
            _update_worker_stats(worker_id, "pipeline", status == "done", duration_seconds)

        logger.info("[回调] job=%s status=%s worker=%s", job_id, status, worker_id)
        return jsonify({"ok": True})
    except Exception as e:
        logger.error("[回调] 处理失败: %s", e)
        return jsonify({"ok": False, "error": str(e)}), 500


def _update_worker_stats(worker_id: str, worker_type: str, success: bool, duration_seconds: int):
    """更新 Worker 业绩统计表。"""
    try:
        with _get_conn() as conn:
            with conn.cursor() as cur:
                _shared_upsert_worker_stats(cur, worker_id, worker_type, success, duration_seconds)
            conn.commit()
    except Exception as e:
        logger.warning("更新 Worker 统计失败: %s", e)


# ═══════════════════════════════════════════════════════════
# 5. 调度器 — 后台线程
# ═══════════════════════════════════════════════════════════

_scheduler_thread = None
_scheduler_stop = threading.Event()
_last_cleanup = 0

# ── 调度器运行时状态（供面板实时展示）──
_scheduler_runtime = {
    "last_check_ts": 0.0,          # 最后一次检查时间戳
    "last_check_str": "",          # 最后一次检查时间字符串
    "last_pending": 0,             # 最后一次检查到的待处理数
    "last_trigger_ts": 0.0,       # 最后一次触发 Worker 时间戳
    "last_trigger_str": "",       # 最后一次触发 Worker 时间字符串
    "last_trigger_worker": "",   # 最后一次触发的 Worker URL
    "last_error": "",             # 最后一次错误信息
    "last_error_ts": 0.0,         # 最后一次错误时间戳
    "loop_count": 0,              # 总循环次数
    "trigger_count": 0,           # 总触发次数
    "error_count": 0,             # 总错误次数
    "reset_count": 0,             # 总重置超时任务次数
    "gh_in_progress": 0,          # GitHub Actions 当前运行中数（账号池合计）
    "gh_dispatch_count": 0,       # GitHub Actions 累计派发次数
    "gh_last_dispatch_str": "",   # 最后一次向 GitHub 派发的时间
    "gh_last_dispatch_account": "",  # 最后一次派发的 GitHub 账号
}


# ── Worker 健康检查缓存 + 失败退避 ──
_HEALTH_CACHE_TTL_S = 3.0      # /health 结果缓存（面板 5s 轮询 + 调度循环共用，避免重复探测）
_STATUS_CACHE_TTL_S = 5.0      # /status 详情缓存（面板展示用）
_WORKER_FAIL_BACKOFF_BASE_S = 30.0
_WORKER_FAIL_BACKOFF_MAX_S = 300.0
_health_cache_lock = threading.Lock()
_health_cache: dict[str, tuple[float, dict | None]] = {}
_status_cache: dict[str, tuple[float, dict | None]] = {}
_worker_fail_state: dict[str, dict] = {}


def _check_worker_health(worker_url: str, use_cache: bool = True) -> dict | None:
    """检查 Worker 健康状态，返回 {ok, free_slots, total_slots, ...} 或 None。

    use_cache=True 时命中 3 秒内的缓存结果，避免面板轮询与调度循环重复请求外部 Worker。
    """
    now = time.time()
    if use_cache:
        with _health_cache_lock:
            hit = _health_cache.get(worker_url)
            if hit and (now - hit[0]) < _HEALTH_CACHE_TTL_S:
                return hit[1]
    result = None
    try:
        resp = requests.get(f"{worker_url}/health", timeout=8, headers=relay_headers())
        if resp.status_code == 200:
            result = resp.json()
    except Exception:
        pass
    with _health_cache_lock:
        _health_cache[worker_url] = (time.time(), result)
    return result


def _check_workers_health_parallel(worker_urls: list[str], use_cache: bool = True) -> dict[str, dict | None]:
    """并发探测多个 Worker 的 /health，返回 {url: health|None}。"""
    if not worker_urls:
        return {}
    workers = min(8, len(worker_urls))
    with ThreadPoolExecutor(max_workers=workers) as pool:
        results = list(pool.map(lambda u: _check_worker_health(u, use_cache=use_cache), worker_urls))
    return dict(zip(worker_urls, results))


def _fetch_worker_status(worker_url: str, use_cache: bool = True) -> dict | None:
    """获取 Worker 详细状态（/status 端点），包含当前任务、进度、槽位详情。"""
    now = time.time()
    if use_cache:
        with _health_cache_lock:
            hit = _status_cache.get(worker_url)
            if hit and (now - hit[0]) < _STATUS_CACHE_TTL_S:
                return hit[1]
    result = None
    try:
        resp = requests.get(f"{worker_url}/status", timeout=10, headers=relay_headers())
        if resp.status_code == 200:
            result = resp.json()
    except Exception:
        pass
    with _health_cache_lock:
        _status_cache[worker_url] = (time.time(), result)
    return result


def _worker_backoff_remaining(worker_url: str) -> float:
    """返回该 Worker 剩余退避秒数（0 表示不在退避期）。"""
    with _health_cache_lock:
        state = _worker_fail_state.get(worker_url)
        if not state:
            return 0.0
        return max(0.0, float(state.get("skip_until", 0.0)) - time.time())


def _mark_worker_failure(worker_url: str, reason: str = ""):
    """记录一次失败并指数退避（30s → 60s → 120s → 240s，上限 300s）。"""
    now = time.time()
    with _health_cache_lock:
        state = _worker_fail_state.setdefault(worker_url, {"fails": 0, "skip_until": 0.0, "reason": ""})
        state["fails"] = int(state.get("fails", 0)) + 1
        backoff = min(_WORKER_FAIL_BACKOFF_MAX_S, _WORKER_FAIL_BACKOFF_BASE_S * (2 ** (state["fails"] - 1)))
        state["skip_until"] = now + backoff
        state["reason"] = reason
    logger.warning("[调度] Worker %s 失败 %d 次（%s），退避 %.0fs", worker_url, state["fails"], reason or "-", backoff)


def _mark_worker_success(worker_url: str):
    with _health_cache_lock:
        state = _worker_fail_state.get(worker_url)
        if state and (state.get("fails") or state.get("skip_until")):
            logger.info("[调度] Worker %s 恢复正常，清除退避", worker_url)
        _worker_fail_state.pop(worker_url, None)


def _trigger_worker_process_detail(worker_url: str) -> int | None:
    """触发 Worker 认领并处理一个任务，返回 HTTP 状态码（异常返回 None）。"""
    try:
        resp = requests.post(f"{worker_url}/process", timeout=30, headers=relay_headers())
        return resp.status_code
    except Exception as e:
        logger.debug("触发 Worker %s 失败: %s", worker_url, e)
        return None


def _trigger_worker_process(worker_url: str) -> bool:
    """触发 Worker 认领并处理一个任务（bool 包装，供 /api/trigger 使用）。"""
    return _trigger_worker_process_detail(worker_url) == 200


def _reset_stuck_jobs():
    """处理心跳超时的 processing 任务：改回 pending 重试，超过上限才置 failed。

    判定依据为 COALESCE(heartbeat_at, claimed_at, created_at) 超过 stuck_timeout_m。
    Worker 运行期间会每 60s 续约 heartbeat_at；不再直接 DELETE，保留任务记录与失败原因。
    """
    try:
        timeout_m = int(_cfg("stuck_timeout_m", STUCK_TIMEOUT_M))
        max_retries = max(1, int(_cfg("max_job_retries", 3)))
        rows = _fetch_all(
            """UPDATE public.hf_jobs
                  SET retry_count = COALESCE(retry_count, 0) + 1,
                      status = CASE WHEN COALESCE(retry_count, 0) + 1 >= %s THEN 'failed' ELSE 'pending' END,
                      worker_id = NULL,
                      claimed_at = NULL,
                      heartbeat_at = NULL,
                      finished_at = CASE WHEN COALESCE(retry_count, 0) + 1 >= %s THEN now() ELSE NULL END,
                      error_message = CASE WHEN COALESCE(retry_count, 0) + 1 >= %s
                                           THEN '心跳超时且已达最大重试次数，任务终止'
                                           ELSE '心跳超时，任务已重新入队' END
                WHERE job_type = 'tg_cache_pipeline'
                  AND status = 'processing'
                  AND COALESCE(heartbeat_at, claimed_at, created_at) < now() - make_interval(mins => %s)
              RETURNING job_id, status""",
            (max_retries, max_retries, max_retries, timeout_m),
        )
        count = len(rows or [])
        if count > 0:
            requeued = sum(1 for r in rows if r.get("status") == "pending")
            failed = count - requeued
            logger.info("[调度] 心跳超时处理 %d 个任务：重新入队 %d，转失败 %d（max_retries=%d）", count, requeued, failed, max_retries)
        _scheduler_runtime["reset_count"] += count
        return count
    except Exception as e:
        logger.warning("[调度] 重置超时任务失败: %s", e)
        _scheduler_runtime["last_error"] = f"重置超时任务失败: {e}"
        _scheduler_runtime["last_error_ts"] = time.time()
        _scheduler_runtime["error_count"] += 1
        return 0


# ═══════════════════════════════════════════════════════════
# 5.5 GitHub Actions 扩容（混合模式）— 账号池 + 独立代理 + 溢出调度
# ═══════════════════════════════════════════════════════════

_GH_API = "https://api.github.com"
_GH_WORKFLOW_DEFAULT = "gh-worker.yml"
_GH_DISPATCH_DEDUP_WINDOW_S = 90.0   # 已派发但 GitHub API 尚未反映的 run 保护窗口
_GH_FAIL_BACKOFF_S = 300.0           # 派发失败/限流后的账号退避
_GH_POLL_INTERVAL_MIN = 10
_GH_POLL_INTERVAL_MAX = 300

_gh_state_lock = threading.RLock()
_gh_state: dict = {
    "accounts": {},          # account_id -> 运行态缓存（in_progress/runs/last_error/...）
    "dispatch_count": 0,
    "last_dispatch_str": "",
    "last_dispatch_account": "",
}
_gh_poll_inflight = False


def _mask_secret(value: str) -> str:
    v = str(value or "")
    if not v:
        return ""
    if len(v) <= 8:
        return "***"
    return f"{v[:4]}***{v[-4:]}"


def _mask_proxy(proxy: str) -> str:
    """脱敏代理 URL 中的账号密码部分，保留协议/主机/端口便于识别。"""
    p = str(proxy or "").strip()
    if not p:
        return ""
    try:
        from urllib.parse import urlsplit, urlunsplit
        parts = urlsplit(p)
        if parts.username or parts.password:
            host = parts.hostname or ""
            port = f":{parts.port}" if parts.port else ""
            return urlunsplit((parts.scheme, f"***@{host}{port}", parts.path, parts.query, parts.fragment))
    except Exception:
        pass
    if "://" in p and "@" in p:
        scheme, rest = p.split("://", 1)
        return f"{scheme}://***@{rest.split('@', 1)[1]}"
    return p


def _gh_clamp_int(val, lo: int, hi: int, default: int) -> int:
    try:
        n = int(val)
    except (TypeError, ValueError):
        return default
    return max(lo, min(hi, n))


def _gh_sanitize_label(text: str) -> str:
    return re.sub(r"[^A-Za-z0-9_]", "", str(text or "").strip())[:12]


def _gh_account_public(acc: dict) -> dict:
    """账号脱敏视图（绝不返回 token 与代理密码）。"""
    out = dict(acc)
    out["token"] = ""
    out["has_token"] = bool(acc.get("token"))
    out["token_masked"] = _mask_secret(acc.get("token", ""))
    out["proxy_masked"] = _mask_proxy(acc.get("proxy", ""))
    out["proxy"] = ""
    out["has_proxy"] = bool(acc.get("proxy"))
    return out


def _gh_accounts_raw() -> list[dict]:
    with _runtime_config_lock:
        accounts = _runtime_config.get("gh_accounts", [])
        if not isinstance(accounts, list):
            return []
        return [dict(a) for a in accounts if isinstance(a, dict)]


def _gh_save_accounts(accounts: list[dict]) -> None:
    _set_cfg("gh_accounts", accounts)
    _save_runtime_config()


# 自动写入 fork 仓库的三个 Actions Secret（值由中继自身配置推导，不回显明文）
_GH_SECRET_NAMES = ("POSTGRES_DSN", "VPS_RELAY_URL", "RELAY_API_KEY")
_GH_DEFAULT_PUBLIC_HOST = "202.93.4.34"


def _gh_secret_values() -> dict:
    """生成要写入 fork 的 Secret 值：数据库 DSN 把容器内主机名 postgres 换成公网地址。"""
    host = (os.environ.get("RELAY_PUBLIC_HOST") or _GH_DEFAULT_PUBLIC_HOST).strip()
    dsn = str(POSTGRES_DSN or "")
    if "@postgres:" in dsn:
        dsn = dsn.replace("@postgres:", f"@{host}:", 1)
    relay_url = (os.environ.get("RELAY_PUBLIC_URL") or "").strip() or f"http://{host}:{WEB_PORT}"
    return {
        "POSTGRES_DSN": dsn,
        "VPS_RELAY_URL": relay_url,
        "RELAY_API_KEY": str(get_relay_api_key() or ""),
    }


def _gh_mask_dsn(dsn: str) -> str:
    try:
        from urllib.parse import urlsplit, urlunsplit
        parts = urlsplit(dsn)
        if parts.password:
            host = parts.hostname or ""
            port = f":{parts.port}" if parts.port else ""
            return urlunsplit((parts.scheme, f"{parts.username}:***@{host}{port}", parts.path, parts.query, parts.fragment))
    except Exception:
        pass
    return "***"


def _gh_repo_meta(account: dict) -> tuple[str, str, str]:
    owner = str(account.get("owner") or "").strip()
    repo = str(account.get("repo") or "").strip()
    workflow = str(account.get("workflow") or _GH_WORKFLOW_DEFAULT).strip() or _GH_WORKFLOW_DEFAULT
    return owner, repo, workflow


def _gh_state_for(acc_id: str) -> dict:
    with _gh_state_lock:
        return _gh_state["accounts"].setdefault(acc_id, {
            "in_progress": 0,
            "runs": [],
            "last_error": "",
            "last_check_ts": 0.0,
            "last_check_str": "",
            "token_ok": None,
            "recent_dispatch_ts": [],
            "backoff_until": 0.0,
            "last_dispatch_ts": 0.0,
        })


def _gh_http(account: dict, method: str, path: str, body: dict | None = None, timeout: int = 12):
    """调用 GitHub REST API（走该账号独立代理）。返回 (status_code, data, error)。"""
    token = str(account.get("token") or "").strip()
    if not token:
        return 0, None, "缺少 token"
    proxy = str(account.get("proxy") or "").strip()
    proxies = {"http": proxy, "https": proxy} if proxy else None
    headers = {
        "Authorization": f"Bearer {token}",
        "Accept": "application/vnd.github+json",
        "X-GitHub-Api-Version": "2022-11-28",
        "User-Agent": "audiobook-relay-gh-overflow",
    }
    url = path if path.startswith("http") else f"{_GH_API}{path}"
    try:
        resp = requests.request(method, url, headers=headers, json=body, proxies=proxies, timeout=timeout)
    except Exception as e:
        return 0, None, f"请求失败: {type(e).__name__}: {e}"
    data = None
    if resp.content:
        try:
            data = resp.json()
        except Exception:
            data = resp.text[:500]
    if resp.status_code >= 400:
        msg = ""
        if isinstance(data, dict):
            msg = str(data.get("message") or "")
        return resp.status_code, data, msg or f"HTTP {resp.status_code}"
    return resp.status_code, data, ""


def _gh_poll_account(account: dict, force: bool = False) -> dict:
    """刷新单个账号的活动 run 数（按 gh_poll_interval 缓存）。"""
    acc_id = str(account.get("id") or "")
    now = time.time()
    interval = _gh_clamp_int(_cfg("gh_poll_interval", 20), _GH_POLL_INTERVAL_MIN, _GH_POLL_INTERVAL_MAX, 20)
    st = _gh_state_for(acc_id)
    with _gh_state_lock:
        if not force and st.get("last_check_ts") and (now - st["last_check_ts"]) < interval:
            return dict(st)
    owner, repo, workflow = _gh_repo_meta(account)
    out = {
        "in_progress": 0,
        "runs": [],
        "last_error": "",
        "last_check_ts": now,
        "last_check_str": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "token_ok": None,
    }
    code, data, err = _gh_http(
        account, "GET",
        f"/repos/{owner}/{repo}/actions/workflows/{workflow}/runs?per_page=50",
        timeout=10,
    )
    if code == 200 and isinstance(data, dict):
        runs = []
        active = 0
        for r in data.get("workflow_runs") or []:
            status = r.get("status") or ""
            if status != "completed":
                active += 1
            runs.append({
                "id": r.get("id"),
                "status": status,
                "conclusion": r.get("conclusion"),
                "created_at": r.get("created_at"),
                "html_url": r.get("html_url"),
                "display_title": r.get("display_title") or "",
            })
        out["in_progress"] = active
        out["runs"] = runs[:10]
        out["token_ok"] = True
    else:
        out["last_error"] = err or f"HTTP {code}"
        if code in (401, 403, 404, 422):
            out["token_ok"] = False
    with _gh_state_lock:
        # 保留派发相关字段与退避时间，不被轮询覆盖
        st.update(out)
        return dict(st)


def _gh_poll_all(force: bool = False) -> None:
    """并发刷新全部启用账号的活动 run 数（带缓存与进行中保护，避免面板轮询堆积请求）。"""
    global _gh_poll_inflight
    accounts = [a for a in _gh_accounts_raw() if a.get("enabled", True)]
    if not accounts:
        return
    with _gh_state_lock:
        if _gh_poll_inflight and not force:
            return
        _gh_poll_inflight = True
    try:
        with ThreadPoolExecutor(max_workers=min(8, len(accounts))) as pool:
            list(pool.map(lambda a: _gh_poll_account_safe(a, force), accounts))
    finally:
        with _gh_state_lock:
            _gh_poll_inflight = False


def _gh_poll_account_safe(account: dict, force: bool = False) -> None:
    try:
        _gh_poll_account(account, force=force)
    except Exception as e:
        logger.debug("[GH] 轮询账号状态失败: %s", e)


def _gh_effective_active(account: dict) -> int:
    """账号当前占用的 GitHub 并发槽位：API 活动 run 数 vs 近期刚派发尚未反映的 run 数取大。"""
    acc_id = str(account.get("id") or "")
    now = time.time()
    st = _gh_state_for(acc_id)
    with _gh_state_lock:
        api_active = int(st.get("in_progress", 0) or 0)
        recent = [t for t in (st.get("recent_dispatch_ts") or []) if now - t < _GH_DISPATCH_DEDUP_WINDOW_S]
        st["recent_dispatch_ts"] = recent
        return max(api_active, len(recent))



def _gh_mask_proxy_for_msg(proxy: str) -> str:
    return _mask_proxy(proxy) or "直连"


def _gh_check_proxy(proxy: str, token: str = "", timeout: int = 10) -> dict:
    """测试代理（或直连）连通性：出口 IP/耗时 + GitHub API 可达性。"""
    p = str(proxy or "").strip()
    proxies = {"http": p, "https": p} if p else None
    ua = {"User-Agent": "audiobook-relay-proxy-check"}
    out = {
        "ok": False,
        "mode": "proxy" if p else "direct",
        "proxy_masked": _gh_mask_proxy_for_msg(p),
        "egress_ip": "",
        "latency_ms": None,
        "github_code": 0,
        "github_login": "",
        "errors": [],
    }
    t0 = time.time()
    try:
        r = requests.get("https://api.ipify.org?format=json", proxies=proxies, headers=ua, timeout=timeout)
        out["latency_ms"] = int((time.time() - t0) * 1000)
        if r.status_code == 200:
            try:
                out["egress_ip"] = str(r.json().get("ip") or "")
            except Exception:
                out["egress_ip"] = (r.text or "").strip()[:64]
        else:
            out["errors"].append(f"出口 IP 探测返回 HTTP {r.status_code}")
    except Exception as e:
        out["errors"].append(f"代理不可用: {type(e).__name__}: {str(e)[:120]}")
        return out

    headers = dict(ua)
    path = "/rate_limit"
    if token:
        headers["Authorization"] = f"Bearer {token}"
        headers["Accept"] = "application/vnd.github+json"
        headers["X-GitHub-Api-Version"] = "2022-11-28"
        path = "/user"
    try:
        rg = requests.get(f"{_GH_API}{path}", headers=headers, proxies=proxies, timeout=timeout + 5)
        out["github_code"] = rg.status_code
        if rg.status_code == 200:
            if token:
                try:
                    out["github_login"] = str((rg.json() or {}).get("login") or "")
                except Exception:
                    out["github_login"] = ""
        else:
            out["errors"].append(f"GitHub API 返回 HTTP {rg.status_code}")
    except Exception as e:
        out["errors"].append(f"GitHub API 不可达: {type(e).__name__}: {str(e)[:120]}")

    out["ok"] = (not out["errors"]) and bool(out["egress_ip"]) and out["github_code"] == 200
    return out

def _gh_account_backoff_remaining(acc_id: str) -> float:
    st = _gh_state_for(acc_id)
    with _gh_state_lock:
        return max(0.0, float(st.get("backoff_until", 0.0) or 0.0) - time.time())


def _gh_mark_account_backoff(acc_id: str, reason: str) -> None:
    st = _gh_state_for(acc_id)
    with _gh_state_lock:
        st["backoff_until"] = time.time() + _GH_FAIL_BACKOFF_S
        st["last_error"] = reason


def _gh_dispatch_run(account: dict, job_id: str = "0", job_type: str = "tg_cache_pipeline") -> tuple[bool, str]:
    """向指定账号的仓库 fork 派发一次 workflow_dispatch。"""
    owner, repo, workflow = _gh_repo_meta(account)
    if not owner or not repo:
        return False, "账号缺少 owner/repo"
    acc_id = str(account.get("id") or "")
    label = _gh_sanitize_label(account.get("name")) or _gh_sanitize_label(owner) or "acc"
    body = {
        "ref": str(account.get("ref") or "main").strip() or "main",
        "inputs": {
            "job_id": str(job_id or "0"),
            "dry_run": "false",
            "job_type": str(job_type or "tg_cache_pipeline"),
            "worker_label": label,
        },
    }
    code, data, err = _gh_http(
        account, "POST",
        f"/repos/{owner}/{repo}/actions/workflows/{workflow}/dispatches",
        body=body, timeout=15,
    )
    now = time.time()
    if code == 204:
        st = _gh_state_for(acc_id)
        with _gh_state_lock:
            recent = [t for t in (st.get("recent_dispatch_ts") or []) if now - t < 600]
            recent.append(now)
            st["recent_dispatch_ts"] = recent
            st["last_dispatch_ts"] = now
            st["backoff_until"] = 0.0
            st["last_error"] = ""
            _gh_state["dispatch_count"] = int(_gh_state.get("dispatch_count", 0)) + 1
            _gh_state["last_dispatch_str"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            _gh_state["last_dispatch_account"] = str(account.get("name") or owner)
            _scheduler_runtime["gh_dispatch_count"] = _gh_state["dispatch_count"]
            _scheduler_runtime["gh_last_dispatch_str"] = _gh_state["last_dispatch_str"]
            _scheduler_runtime["gh_last_dispatch_account"] = _gh_state["last_dispatch_account"]
        return True, "dispatched"
    msg = err or f"HTTP {code}"
    _gh_mark_account_backoff(acc_id, f"派发失败 HTTP {code}: {msg}")
    return False, msg



def _gh_persist_secrets_ready(acc_id: str, ready) -> None:
    accounts = _gh_accounts_raw()
    changed = False
    for a in accounts:
        if str(a.get("id")) == acc_id and a.get("secrets_ready") != ready:
            a["secrets_ready"] = ready
            changed = True
    if changed:
        _gh_save_accounts(accounts)


def _gh_account_secrets_ok(acc: dict) -> bool:
    """派发闸门：Secrets 未确认齐全的账号不接单。

    True 直接放行；False 直接拒绝；None（尚未检查）做一次只读探测（300s 节流），
    探测结果会回写账号配置；无 Secrets 读权限时放行（无法判断，不阻塞已有账号）。
    """
    ready = acc.get("secrets_ready")
    if ready is True:
        return True
    if ready is False:
        return False
    acc_id = str(acc.get("id") or "")
    st = _gh_state_for(acc_id)
    now = time.time()
    with _gh_state_lock:
        last_ts = float(st.get("secrets_checked_ts", 0.0) or 0.0)
        if now - last_ts < 300:
            cached = st.get("secrets_checked")
            return cached is not False
        st["secrets_checked_ts"] = now
    probe = _gh_probe_secrets_readonly(acc)
    with _gh_state_lock:
        st["secrets_checked"] = probe
    if probe is True:
        _gh_persist_secrets_ready(acc_id, True)
        return True
    if probe is False:
        _gh_persist_secrets_ready(acc_id, False)
        logger.warning(
            "[调度][GH] 账号 %s Secrets 不齐全，跳过派发（请在面板点“配置Secrets”）",
            acc.get("name") or acc.get("owner"),
        )
        return False
    return True


def _gh_dispatch_for_backlog(pending: int) -> int:
    """HF 满载且排队超过阈值时，用 GitHub 账号池补足溢出并发。返回本次派发数。"""
    if not _cfg("gh_enabled", False):
        return 0
    threshold = max(0, int(_cfg("gh_backlog_threshold", 6) or 0))
    max_conc = _gh_clamp_int(_cfg("gh_max_concurrent", 4), 0, 20, 4)
    if max_conc <= 0 or pending <= threshold:
        return 0
    accounts = [a for a in _gh_accounts_raw() if a.get("enabled", True)]
    # Secrets 未确认齐全的账号不接单（新账号默认停用，且保存时会自动写入 Secrets）
    accounts = [a for a in accounts if _gh_account_secrets_ok(a)]
    if not accounts:
        return 0
    _gh_poll_all()
    with _gh_state_lock:
        active_total = sum(_gh_effective_active(a) for a in accounts)
    budget = min(max_conc - active_total, pending - threshold)
    dispatched = 0
    for _ in range(max(0, budget)):
        candidates = []
        for acc in accounts:
            acc_id = str(acc.get("id") or "")
            if _gh_account_backoff_remaining(acc_id) > 0:
                continue
            cap = _gh_clamp_int(acc.get("max_concurrent", 1), 1, 10, 1)
            used = _gh_effective_active(acc)
            if used < cap:
                st = _gh_state_for(acc_id)
                with _gh_state_lock:
                    last_ts = float(st.get("last_dispatch_ts", 0.0) or 0.0)
                candidates.append((used / cap, last_ts, acc))
        if not candidates:
            break
        candidates.sort(key=lambda x: (x[0], x[1]))
        chosen = candidates[0][2]
        ok, msg = _gh_dispatch_run(chosen)
        if ok:
            dispatched += 1
            logger.info(
                "[调度][GH] 派发账号 %s (%s/%s) 执行 GitHub Actions (pending=%d, 阈值=%d, 账号并发=%d/%d, 本轮已派发=%d)",
                chosen.get("name") or chosen.get("owner"), chosen.get("owner"), chosen.get("repo"),
                pending, threshold, _gh_effective_active(chosen),
                _gh_clamp_int(chosen.get("max_concurrent", 1), 1, 10, 1), dispatched,
            )
        else:
            logger.warning(
                "[调度][GH] 账号 %s 派发失败: %s",
                chosen.get("name") or chosen.get("owner"), msg,
            )
    return dispatched


def _gh_build_account(data: dict, existing: dict | None, is_create: bool) -> tuple[dict | None, str]:
    """校验并合并账号配置；更新时 token/proxy 含 *** 或留空表示保持原值。"""
    base = dict(existing or {})

    def _s(key: str, default: str = "") -> str:
        val = data.get(key, base.get(key, default))
        return str(val if val is not None else "").strip()

    name = _s("name")
    owner = _s("owner")
    repo = _s("repo")
    workflow = _s("workflow") or _GH_WORKFLOW_DEFAULT
    ref = _s("ref") or "main"
    if not owner or not re.match(r"^[A-Za-z0-9](?:[A-Za-z0-9-]{0,38})$", owner):
        return None, "GitHub 用户名（owner）不合法"
    if not repo or not re.match(r"^[A-Za-z0-9_.-]+$", repo):
        return None, "仓库名（repo）不合法"
    if not re.match(r"^[A-Za-z0-9_.-]+$", workflow):
        return None, "workflow 文件名校验失败（例如 gh-worker.yml）"
    name = name[:40] or owner

    token_in = data.get("token")
    if token_in is None:
        token = str(base.get("token") or "")
    else:
        token_in = str(token_in).strip()
        token = str(base.get("token") or "") if (not token_in or "***" in token_in) else token_in
    if is_create and not token:
        return None, "必须填写 GitHub Token（PAT）"

    proxy_in = data.get("proxy")
    if proxy_in is None:
        proxy = str(base.get("proxy") or "")
    else:
        proxy_in = str(proxy_in).strip()
        proxy = str(base.get("proxy") or "") if "***" in proxy_in else proxy_in
    if proxy and not re.match(r"^(socks5h?|socks4a?|https?)://", proxy, re.I):
        return None, "代理需以 socks5h:// 或 http:// 等协议开头；留空表示直连"

    max_conc = _gh_clamp_int(data.get("max_concurrent", base.get("max_concurrent", 1)), 1, 10, 1)
    if "enabled" in data:
        enabled = data.get("enabled")
        if isinstance(enabled, str):
            enabled = enabled.strip().lower() in ("1", "true", "yes", "on")
        enabled = bool(enabled)
    else:
        # 新建账号默认停用：Secrets 未确认前不应接单，避免派发出去必然失败
        enabled = bool(base.get("enabled", False if is_create else True))

    note = str(data.get("note", base.get("note", "")) or "").strip()[:200]
    acc = {
        "id": str(base.get("id") or uuid.uuid4().hex[:8]),
        "name": name,
        "owner": owner,
        "repo": repo,
        "workflow": workflow,
        "ref": ref[:80],
        "token": token,
        "proxy": proxy,
        "max_concurrent": max_conc,
        "enabled": enabled,
        "note": note,
        # True=Secrets 已确认齐全 / False=缺失或写入失败 / None=尚未检查
        "secrets_ready": base.get("secrets_ready"),
    }
    return acc, ""


def _gh_status_payload() -> dict:
    """面板/接口用 GitHub 扩容状态（账号已脱敏）。"""
    accounts = _gh_accounts_raw()
    enabled_accounts = [a for a in accounts if a.get("enabled", True)]
    if enabled_accounts:
        _gh_poll_all()
    items = []
    total_active = 0
    for a in accounts:
        acc_id = str(a.get("id") or "")
        st = _gh_state_for(acc_id)
        with _gh_state_lock:
            st_copy = dict(st)
        enabled = bool(a.get("enabled", True))
        active = _gh_effective_active(a) if enabled else int(st_copy.get("in_progress", 0) or 0)
        if enabled:
            total_active += active
        pub = _gh_account_public(a)
        pub.update({
            "in_progress": active,
            "api_in_progress": int(st_copy.get("in_progress", 0) or 0),
            "max_concurrent": _gh_clamp_int(a.get("max_concurrent", 1), 1, 10, 1),
            "enabled": enabled,
            "token_ok": st_copy.get("token_ok"),
            "last_error": st_copy.get("last_error", ""),
            "last_check_str": st_copy.get("last_check_str", ""),
            "backoff_seconds": int(_gh_account_backoff_remaining(acc_id)),
            "recent_runs": (st_copy.get("runs") or [])[:3],
        })
        items.append(pub)
    _scheduler_runtime["gh_in_progress"] = total_active
    return {
        "enabled": bool(_cfg("gh_enabled", False)),
        "backlog_threshold": _gh_clamp_int(_cfg("gh_backlog_threshold", 6), 0, 1000, 6),
        "max_concurrent": _gh_clamp_int(_cfg("gh_max_concurrent", 4), 0, 20, 4),
        "poll_interval": _gh_clamp_int(_cfg("gh_poll_interval", 20), _GH_POLL_INTERVAL_MIN, _GH_POLL_INTERVAL_MAX, 20),
        "in_progress_total": total_active,
        "dispatch_count": int(_gh_state.get("dispatch_count", 0)),
        "last_dispatch_str": _gh_state.get("last_dispatch_str", ""),
        "last_dispatch_account": _gh_state.get("last_dispatch_account", ""),
        "accounts": items,
    }


@app.route("/api/gh-accounts", methods=["GET", "POST"])
def api_gh_accounts():
    """GitHub 扩容账号池：查询（脱敏）/ 新增。"""
    if request.method == "GET":
        return jsonify({"ok": True, "accounts": _gh_status_payload()["accounts"]})
    data = request.get_json(silent=True) or {}
    acc, err = _gh_build_account(data, None, is_create=True)
    if err:
        return jsonify({"ok": False, "error": err}), 400
    accounts = _gh_accounts_raw()
    secrets_res = None
    if data.get("auto_secrets", True):
        secrets_res = _gh_setup_secrets_for(acc)
        acc["secrets_ready"] = bool(secrets_res.get("ok"))
        if not secrets_res.get("ok") and acc.get("enabled"):
            acc["enabled"] = False
            secrets_res["forced_disabled"] = True
    accounts.append(acc)
    _gh_save_accounts(accounts)
    logger.info(
        "[GH] 新增账号: %s (%s/%s), enabled=%s, secrets_ready=%s",
        acc["name"], acc["owner"], acc["repo"], acc["enabled"], acc.get("secrets_ready"),
    )
    return jsonify({"ok": True, "account": _gh_account_public(acc), "secrets": secrets_res})


@app.route("/api/gh-accounts/<account_id>", methods=["POST", "PUT", "DELETE"])
def api_gh_account_detail(account_id):
    """GitHub 账号：更新（部分字段）/ 删除。"""
    accounts = _gh_accounts_raw()
    idx = next((i for i, a in enumerate(accounts) if str(a.get("id")) == account_id), -1)
    if idx < 0:
        return jsonify({"ok": False, "error": "账号不存在"}), 404
    if request.method == "DELETE":
        removed = accounts.pop(idx)
        _gh_save_accounts(accounts)
        with _gh_state_lock:
            _gh_state["accounts"].pop(account_id, None)
        logger.info("[GH] 删除账号: %s (%s/%s)", removed.get("name"), removed.get("owner"), removed.get("repo"))
        return jsonify({"ok": True})
    data = request.get_json(silent=True) or {}
    acc, err = _gh_build_account(data, accounts[idx], is_create=False)
    if err:
        return jsonify({"ok": False, "error": err}), 400
    secrets_res = None
    if data.get("auto_secrets", True):
        secrets_res = _gh_setup_secrets_for(acc)
        acc["secrets_ready"] = bool(secrets_res.get("ok"))
        if not secrets_res.get("ok") and acc.get("enabled"):
            acc["enabled"] = False
            secrets_res["forced_disabled"] = True
    accounts[idx] = acc
    _gh_save_accounts(accounts)
    with _gh_state_lock:
        _gh_state["accounts"].pop(account_id, None)
    logger.info(
        "[GH] 更新账号: %s (%s/%s), enabled=%s, secrets_ready=%s",
        acc["name"], acc["owner"], acc["repo"], acc["enabled"], acc.get("secrets_ready"),
    )
    return jsonify({"ok": True, "account": _gh_account_public(acc), "secrets": secrets_res})


@app.route("/api/gh-accounts/<account_id>/test", methods=["POST"])
def api_gh_account_test(account_id):
    """只读连通性测试：验证 token、仓库、workflow 是否就绪（不派发任务）。"""
    acc = next((a for a in _gh_accounts_raw() if str(a.get("id")) == account_id), None)
    if not acc:
        return jsonify({"ok": False, "error": "账号不存在"}), 404
    owner, repo, workflow = _gh_repo_meta(acc)
    out = {"ok": False, "user": None, "repo": None, "workflow": None, "errors": []}

    code, data, err = _gh_http(acc, "GET", "/user", timeout=20)
    if code == 200 and isinstance(data, dict):
        out["user"] = {"login": data.get("login"), "id": data.get("id")}
    else:
        out["errors"].append(f"token 校验失败: {err or 'HTTP ' + str(code)}")

    code, data, err = _gh_http(acc, "GET", f"/repos/{owner}/{repo}", timeout=20)
    if code == 200 and isinstance(data, dict):
        out["repo"] = {
            "full_name": data.get("full_name"),
            "private": data.get("private"),
            "fork": data.get("fork"),
            "default_branch": data.get("default_branch"),
            "parent": (data.get("parent") or {}).get("full_name"),
            "actions_enabled": ((data.get("actions_permissions") or {}).get("enabled")
                                if isinstance(data.get("actions_permissions"), dict) else None),
        }
    else:
        out["errors"].append(f"仓库访问失败 {owner}/{repo}: {err or 'HTTP ' + str(code)}")

    code, data, err = _gh_http(acc, "GET", f"/repos/{owner}/{repo}/actions/workflows/{workflow}", timeout=20)
    if code == 200 and isinstance(data, dict):
        out["workflow"] = {"name": data.get("name"), "path": data.get("path"), "state": data.get("state")}
    else:
        # 区分两种 404：fork 未启用 Actions（工作流列表为空） vs 文件不存在（fork 太旧需 Sync）
        wcode, wdata, _werr = _gh_http(
            acc, "GET", f"/repos/{owner}/{repo}/actions/workflows?per_page=100", timeout=20
        )
        if code == 404 and wcode == 200 and isinstance(wdata, dict):
            registered = [str(w.get("path") or w.get("name") or "") for w in (wdata.get("workflows") or [])]
            total = int(wdata.get("total_count") or len(registered))
            if total == 0:
                out["errors"].append(
                    "该仓库尚未启用 GitHub Actions（fork 默认禁用）：请用该账号打开 "
                    f"https://github.com/{owner}/{repo}/actions 点“I understand my workflows, go ahead and enable them”后重试"
                )
            elif not any(wf in rp for rp in registered for wf in (workflow,)):
                out["errors"].append(
                    f"工作流文件 {workflow} 不在该仓库默认分支（fork 早于该文件）：请到 "
                    f"https://github.com/{owner}/{repo} 点 Sync fork → Update branch 后重试"
                )
            else:
                out["errors"].append(f"工作流 {workflow} 获取失败: {err or 'HTTP ' + str(code)}")
        else:
            out["errors"].append(f"工作流 {workflow} 未找到或 Actions 未启用: {err or 'HTTP ' + str(code)}")

    scode, sdata, serr = _gh_http(acc, "GET", f"/repos/{owner}/{repo}/actions/secrets?per_page=100", timeout=20)
    if scode == 200 and isinstance(sdata, dict):
        names = sorted(str(x.get("name")) for x in (sdata.get("secrets") or []))
        out["secrets"] = {
            "readable": True,
            "present": names,
            "missing": [n for n in _GH_SECRET_NAMES if n not in names],
        }
    else:
        out["secrets"] = {
            "readable": False,
            "error": serr or f"HTTP {scode}",
            "present": [],
            "missing": list(_GH_SECRET_NAMES),
        }

    if out.get("secrets", {}).get("readable"):
        accounts = _gh_accounts_raw()
        for a in accounts:
            if str(a.get("id")) == account_id:
                a["secrets_ready"] = not out["secrets"].get("missing")
                _gh_save_accounts(accounts)
                out["account_secrets_ready"] = a["secrets_ready"]
                break

    out["ok"] = not out["errors"]
    st = _gh_state_for(account_id)
    with _gh_state_lock:
        if out["ok"]:
            st["last_error"] = ""
        else:
            st["last_error"] = "; ".join(out["errors"])[:300]
    return jsonify(out)


def _gh_setup_secrets_for(acc: dict) -> dict:
    """用该账号 Token 把 POSTGRES_DSN / VPS_RELAY_URL / RELAY_API_KEY 写入其 fork 仓库（需 Secrets: Read and write）。"""
    owner, repo, _workflow = _gh_repo_meta(acc)
    if not owner or not repo:
        return {"ok": False, "error": "账号缺少 owner/repo"}
    values = _gh_secret_values()
    missing_cfg = [k for k, v in values.items() if not v]
    if missing_cfg:
        return {"ok": False, "error": "中继自身缺少配置，无法生成: " + ", ".join(missing_cfg)}
    try:
        from nacl import public as nacl_public
    except Exception:
        return {"ok": False, "error": "中继容器缺少 PyNaCl 依赖，无法加密 Secret"}

    code, keyinfo, err = _gh_http(acc, "GET", f"/repos/{owner}/{repo}/actions/secrets/public-key", timeout=20)
    if code != 200 or not isinstance(keyinfo, dict) or not keyinfo.get("key"):
        return {
            "ok": False,
            "error": f"获取仓库公钥失败（Token 需具备 Secrets: Read and write）: {err or 'HTTP ' + str(code)}",
        }
    box = nacl_public.SealedBox(nacl_public.PublicKey(base64.b64decode(keyinfo["key"])))
    results = []
    for name in _GH_SECRET_NAMES:
        enc = base64.b64encode(box.encrypt(values[name].encode())).decode()
        pcode, _pdata, perr = _gh_http(
            acc, "PUT", f"/repos/{owner}/{repo}/actions/secrets/{name}",
            {"encrypted_value": enc, "key_id": keyinfo.get("key_id")}, timeout=20,
        )
        ok = pcode in (201, 204)
        results.append({
            "name": name, "ok": ok, "code": pcode,
            "error": "" if ok else (perr or f"HTTP {pcode}"),
        })
    lcode, lst, _lerr = _gh_http(acc, "GET", f"/repos/{owner}/{repo}/actions/secrets?per_page=100", timeout=20)
    present = sorted(str(x.get("name")) for x in (lst or {}).get("secrets", [])) if lcode == 200 and isinstance(lst, dict) else []
    ok = all(r["ok"] for r in results) and all(n in present for n in _GH_SECRET_NAMES)
    logger.info(
        "[GH] 账号 %s 自动配置 Secrets: %s",
        acc.get("name") or owner, [(r["name"], r["code"]) for r in results],
    )
    return {
        "ok": ok,
        "results": results,
        "present": present,
        "missing": [n for n in _GH_SECRET_NAMES if n not in present],
        "values": {
            "POSTGRES_DSN": _gh_mask_dsn(values["POSTGRES_DSN"]),
            "VPS_RELAY_URL": values["VPS_RELAY_URL"],
            "RELAY_API_KEY": _mask_secret(values["RELAY_API_KEY"]),
        },
    }


def _gh_probe_secrets_readonly(acc: dict) -> bool | None:
    """只读探测 Secrets 是否齐全：True 齐全 / False 缺失 / None 无法判断（无 Secrets 读权限）。"""
    owner, repo, _workflow = _gh_repo_meta(acc)
    if not owner or not repo:
        return None
    code, data, _err = _gh_http(acc, "GET", f"/repos/{owner}/{repo}/actions/secrets?per_page=100", timeout=15)
    if code != 200 or not isinstance(data, dict):
        return None
    names = {str(x.get("name")) for x in (data.get("secrets") or [])}
    return all(n in names for n in _GH_SECRET_NAMES)


@app.route("/api/gh-accounts/<account_id>/setup-secrets", methods=["POST"])
def api_gh_account_setup_secrets(account_id):
    """用该账号 Token 自动写入 POSTGRES_DSN / VPS_RELAY_URL / RELAY_API_KEY（需 Secrets: Read and write）。"""
    accounts = _gh_accounts_raw()
    idx = next((i for i, a in enumerate(accounts) if str(a.get("id")) == account_id), -1)
    if idx < 0:
        return jsonify({"ok": False, "error": "账号不存在"}), 404
    acc = accounts[idx]
    payload = _gh_setup_secrets_for(acc)
    acc["secrets_ready"] = bool(payload.get("ok"))
    accounts[idx] = acc
    _gh_save_accounts(accounts)
    return jsonify(payload)


@app.route("/api/gh-accounts/<account_id>/test-proxy", methods=["POST"])
def api_gh_account_test_proxy(account_id):
    """测试该账号配置的代理（或直连）连通性：出口 IP/延迟 + 经该代理访问 GitHub API。"""
    acc = next((a for a in _gh_accounts_raw() if str(a.get("id")) == account_id), None)
    if not acc:
        return jsonify({"ok": False, "error": "账号不存在"}), 404
    out = _gh_check_proxy(acc.get("proxy", ""), acc.get("token", ""))
    out["account"] = acc.get("name") or acc.get("owner")
    return jsonify(out)


@app.route("/api/gh-proxy-check", methods=["POST"])
def api_gh_proxy_check():
    """测试表单中尚未保存的代理字符串（不带 token，只验证代理本身是否通）。"""
    data = request.get_json(silent=True) or {}
    proxy = str(data.get("proxy") or "").strip()
    if proxy and "***" in proxy:
        return jsonify({"ok": False, "error": "代理含掩码 ***，请填写完整代理地址（或保存后用账号行的“测试代理”）"}), 400
    if proxy and not re.match(r"^(socks5h?|socks4a?|https?)://", proxy, re.I):
        return jsonify({"ok": False, "error": "代理需以 socks5h:// / socks5:// / http:// / https:// 开头"}), 400
    return jsonify(_gh_check_proxy(proxy, ""))


@app.route("/api/gh-accounts/<account_id>/dispatch", methods=["POST"])
def api_gh_account_dispatch(account_id):
    """手动向指定账号派发一次工作流（用于验证联通性，不受 gh_enabled 限制）。"""
    acc = next((a for a in _gh_accounts_raw() if str(a.get("id")) == account_id), None)
    if not acc:
        return jsonify({"ok": False, "error": "账号不存在"}), 404
    body = request.get_json(silent=True) or {}
    ok, msg = _gh_dispatch_run(
        acc,
        job_id=str(body.get("job_id") or "0"),
        job_type=str(body.get("job_type") or "tg_cache_pipeline"),
    )
    if ok:
        return jsonify({"ok": True, "message": "已派发，请到账号 Actions 页面或运行记录查看"})
    return jsonify({"ok": False, "error": msg}), 502



def _scheduler_loop():
    """调度主循环。"""
    global _last_cleanup
    logger.info("[调度] 调度器启动，间隔 %ds", int(_cfg("check_interval", CHECK_INTERVAL)))

    while not _scheduler_stop.is_set():
        _scheduler_runtime["loop_count"] += 1
        try:
            now_ts = time.time()
            now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            _scheduler_runtime["last_check_ts"] = now_ts
            _scheduler_runtime["last_check_str"] = now_str

            # 定期清理卡住任务
            cleanup_interval = int(_cfg("cleanup_interval", CLEANUP_INTERVAL))
            if now_ts - _last_cleanup > cleanup_interval:
                _reset_stuck_jobs()
                _last_cleanup = now_ts

            # 查询 pending 任务数
            row = _fetch_one(
                "SELECT COUNT(*) AS cnt FROM public.hf_jobs WHERE job_type = 'tg_cache_pipeline' AND status = 'pending'"
            )
            pending = row["cnt"] if row else 0
            _scheduler_runtime["last_pending"] = pending

            if pending > 0:
                # 并发检查所有 Worker 健康状态（3s 缓存），跳过失败退避期内的 Worker
                worker_urls = _cfg("worker_urls") or []
                health_map = _check_workers_health_parallel(worker_urls)
                free_workers: list[tuple[str, int]] = []  # [(url, free_slots)]
                for url in worker_urls:
                    if _worker_backoff_remaining(url) > 0:
                        continue
                    health = health_map.get(url)
                    if not health or not health.get("ok"):
                        _mark_worker_failure(url, "健康检查失败")
                        continue
                    _mark_worker_success(url)
                    free = int(health.get("free_slots", 0) or 0)
                    if free <= 0:
                        continue
                    free_workers.append((url, free))

                if free_workers:
                    # 随机或顺序遍历空闲 Worker
                    if _cfg("scheduler_random_worker", True) and len(free_workers) > 1:
                        import random
                        random.shuffle(free_workers)
                    remaining = pending
                    for url, free in free_workers:
                        if remaining <= 0 or _scheduler_stop.is_set():
                            break
                        # 一个 Worker 可能有多个空闲槽位：逐个触发，每次认领 1 个任务
                        for _ in range(min(free, remaining)):
                            code = _trigger_worker_process_detail(url)
                            if code == 404:
                                # 槽位空闲但已无 pending（竞态），不算失败
                                remaining = 0
                                break
                            if code != 200:
                                _mark_worker_failure(url, f"/process HTTP {code}")
                                break
                            _mark_worker_success(url)
                            remaining -= 1
                            logger.info("[调度] 触发 Worker %s 认领任务 (pending=%d, 该Worker空闲=%d, 剩余=%d)", url, pending, free, remaining)
                            trig_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                            _scheduler_runtime["last_trigger_ts"] = time.time()
                            _scheduler_runtime["last_trigger_str"] = trig_str
                            _scheduler_runtime["last_trigger_worker"] = url
                            _scheduler_runtime["trigger_count"] += 1
                            time.sleep(1)

                # ── 混合模式：HF 无空闲槽位且排队超过阈值 → GitHub Actions 账号池溢出扩容 ──
                if not free_workers:
                    try:
                        _gh_dispatch_for_backlog(pending)
                    except Exception as gh_e:
                        logger.warning("[调度][GH] 溢出扩容异常: %s", gh_e)

        except Exception as e:
            logger.error("[调度] 循环异常: %s", e)
            _scheduler_runtime["last_error"] = str(e)
            _scheduler_runtime["last_error_ts"] = time.time()
            _scheduler_runtime["error_count"] += 1

        check_interval = int(_cfg("check_interval", CHECK_INTERVAL))
        _scheduler_stop.wait(check_interval)

    logger.info("[调度] 调度器已停止")


def start_scheduler():
    global _scheduler_thread
    if _scheduler_thread and _scheduler_thread.is_alive():
        return
    _scheduler_stop.clear()
    _scheduler_thread = threading.Thread(target=_scheduler_loop, daemon=True, name="scheduler")
    _scheduler_thread.start()
    _set_cfg("scheduler_running", True)
    _save_runtime_config()


def stop_scheduler():
    _scheduler_stop.set()
    _set_cfg("scheduler_running", False)
    _save_runtime_config()
    logger.info("[调度] 调度器停止请求已发送")


# ═══════════════════════════════════════════════════════════
# 管理 API
# ═══════════════════════════════════════════════════════════

@app.route("/api/status", methods=["GET"])
def api_status():
    """全局状态。"""
    # 任务统计
    stats = {}
    for status in ("pending", "processing", "done", "failed"):
        row = _fetch_one(
            "SELECT COUNT(*) AS cnt FROM public.hf_jobs WHERE job_type = 'tg_cache_pipeline' AND status = %s",
            (status,),
        )
        stats[status] = row["cnt"] if row else 0

    # Worker 健康 + 详细状态（统一 Worker，同时展示流水线 + 测试槽位）
    # 健康检查并发 + 3s/5s 缓存，避免面板轮询重复探测外部 Worker
    urls = list(_cfg("worker_urls") or [])
    health_map = _check_workers_health_parallel(urls)
    detail_map: dict[str, dict | None] = {}
    if urls:
        with ThreadPoolExecutor(max_workers=min(8, len(urls))) as pool:
            details = list(pool.map(
                lambda u: _fetch_worker_status(u) if (health_map.get(u) or {}).get("ok") else None,
                urls,
            ))
        detail_map = dict(zip(urls, details))
    workers = [{"url": url, "health": health_map.get(url), "detail": detail_map.get(url)} for url in urls]

    # Worker 业绩
    worker_stats = _fetch_all("SELECT * FROM public.hf_worker_stats ORDER BY last_job_at DESC NULLS LAST LIMIT 20")

    # 最近任务
    recent_jobs = _fetch_all(
        "SELECT job_id, job_type, book_id, channel_name, status, worker_id, created_at, finished_at, error_message "
        "FROM public.hf_jobs ORDER BY created_at DESC LIMIT 10"
    )

    return jsonify({
        "stats": stats,
        "workers": workers,
        "worker_stats": worker_stats,
        "recent_jobs": recent_jobs,
        "scheduler_running": _cfg("scheduler_running", False),
        "scheduler_runtime": dict(_scheduler_runtime),
        "gh": _gh_status_payload(),
    })


# 敏感字段列表（GET 时脱敏，POST 时仅当不含 *** 时才更新）
_SENSITIVE_KEYS = {"web_password"}

# 布尔类型字段列表
_BOOL_KEYS = {
    "scheduler_random_worker", "gh_enabled",
}

# 整数类型字段列表
_INT_KEYS = {
    "check_interval", "stuck_timeout_m", "cleanup_interval",
    "worker_slots",
    "gh_backlog_threshold", "gh_max_concurrent", "gh_poll_interval",
}

# 槽位配置合法范围（0 = 不限制，1~16 = 明确上限）
_WORKER_SLOT_KEYS = {"worker_slots"}
_SLOTS_MAX = 16


def _clamp_slots(val) -> int:
    try:
        n = int(val)
    except (TypeError, ValueError):
        return 0
    return max(0, min(_SLOTS_MAX, n))


@app.route("/api/config", methods=["GET", "POST"])
def api_config():
    """读写面板配置（完整配置管理）。"""
    if request.method == "GET":
        with _runtime_config_lock:
            data = dict(_runtime_config)
        # GitHub 账号池含 token/代理密码，仅通过 /api/gh-accounts 脱敏接口管理
        data.pop("gh_accounts", None)
        # 脱敏敏感字段
        for key in _SENSITIVE_KEYS:
            val = data.get(key)
            if val:
                data[key] = f"{str(val)[:8]}***"
        return jsonify(data)

    data = request.get_json(silent=True) or {}

    # 更新配置
    for key, val in data.items():
        if key == "scheduler_running":
            continue  # 调度器状态不通过 config 接口修改
        if key == "gh_accounts":
            logger.warning("[配置] gh_accounts 请通过 /api/gh-accounts 接口管理，已忽略")
            continue
        if key not in _runtime_config or key == "config_version":
            logger.warning("[配置] 忽略未知/只读配置键: %s", key)
            continue
        if key == "worker_urls":
            if isinstance(val, str):
                val = [u.strip() for u in val.split(",") if u.strip()]
            _set_cfg("worker_urls", val)
            continue
        if key in _SENSITIVE_KEYS:
            # 敏感字段：含 *** 表示未修改，跳过
            if val and "***" not in str(val):
                _set_cfg(key, val)
            continue
        if key in _BOOL_KEYS:
            if isinstance(val, str):
                val = val.lower() in ("true", "1", "yes", "on")
            _set_cfg(key, bool(val))
            continue
        if key in _INT_KEYS:
            try:
                ival = int(val)
            except (ValueError, TypeError):
                continue
            if key in _WORKER_SLOT_KEYS:
                ival = _clamp_slots(ival)
            elif key == "gh_backlog_threshold":
                ival = max(0, min(1000, ival))
            elif key == "gh_max_concurrent":
                ival = max(0, min(20, ival))
            elif key == "gh_poll_interval":
                ival = max(10, min(300, ival))
            _set_cfg(key, ival)
            continue
        # 其他字段直接写入
        _set_cfg(key, val)

    _save_runtime_config()
    logger.info("[配置] 面板配置已保存")
    return jsonify({"ok": True})


@app.route("/api/scheduler/start", methods=["POST"])
def api_scheduler_start():
    start_scheduler()
    return jsonify({"ok": True, "message": "调度器已启动"})


@app.route("/api/scheduler/stop", methods=["POST"])
def api_scheduler_stop():
    stop_scheduler()
    return jsonify({"ok": True, "message": "调度器已停止"})


@app.route("/api/trigger", methods=["POST"])
def api_trigger():
    """手动触发指定 Worker 认领任务。"""
    data = request.get_json(silent=True) or {}
    worker_url = data.get("worker_url", "")
    if not worker_url:
        return jsonify({"ok": False, "error": "缺少 worker_url"}), 400
    ok = _trigger_worker_process(worker_url)
    return jsonify({"ok": ok})


@app.route("/api/redeploy-worker", methods=["POST"])
def api_redeploy_worker():
    """触发指定 Worker 重新部署（调用 Worker 的 /redeploy 端点）。"""
    data = request.get_json(silent=True) or {}
    worker_url = data.get("worker_url", "")
    if not worker_url:
        return jsonify({"ok": False, "error": "缺少 worker_url"}), 400
    try:
        resp = requests.post(f"{worker_url}/redeploy", timeout=10, headers=relay_headers())
        result = resp.json()
        logger.info("[重新部署] Worker %s: %s", worker_url, result.get("message", ""))
        return jsonify(result)
    except Exception as e:
        logger.error("[重新部署] Worker %s 失败: %s", worker_url, e)
        return jsonify({"ok": False, "error": str(e)}), 502


@app.route("/api/redeploy-all", methods=["POST"])
def api_redeploy_all():
    """触发所有 Worker 重新部署。"""
    worker_urls = _cfg("worker_urls") or []
    if not worker_urls:
        return jsonify({"ok": False, "error": "未配置 Worker URLs"}), 400
    results = []
    for url in worker_urls:
        try:
            resp = requests.post(f"{url}/redeploy", timeout=10, headers=relay_headers())
            r = resp.json()
            results.append({"url": url, "ok": r.get("ok", False), "message": r.get("message", r.get("error", ""))})
            logger.info("[重新部署] Worker %s: %s", url, r.get("message", ""))
        except Exception as e:
            results.append({"url": url, "ok": False, "error": str(e)})
            logger.error("[重新部署] Worker %s 失败: %s", url, e)
    return jsonify({"ok": True, "results": results})


@app.route("/api/reset-stuck", methods=["POST"])
def api_reset_stuck():
    """手动重置卡住任务。"""
    count = _reset_stuck_jobs()
    return jsonify({"ok": True, "reset": count})


@app.route("/api/delete-pending", methods=["POST"])
def api_delete_pending():
    """删除所有待处理（pending）的 HF 任务。

    可选请求体: {channel_name: "频道名"} 限定频道，不传则删除所有频道。
    """
    data = request.get_json(silent=True) or {}
    channel = data.get("channel_name", "")

    if channel:
        count = _execute(
            "DELETE FROM public.hf_jobs WHERE job_type = 'tg_cache_pipeline' AND status = 'pending' AND channel_name = %s",
            (channel,),
        )
        logger.info("[清理] 删除频道=%s 的 %d 个 pending 任务", channel, count)
    else:
        count = _execute(
            "DELETE FROM public.hf_jobs WHERE job_type = 'tg_cache_pipeline' AND status = 'pending'",
        )
        logger.info("[清理] 删除所有频道的 %d 个 pending 任务", count)

    return jsonify({"ok": True, "deleted": count})


@app.route("/api/clear-worker-stats", methods=["POST"])
def api_clear_worker_stats():
    """清空 Worker 业绩统计表。"""
    count = _execute("DELETE FROM public.hf_worker_stats")
    logger.info("[清理] 清空 %d 条 Worker 业绩统计", count)
    return jsonify({"ok": True, "deleted": count})


@app.route("/api/clear-jobs", methods=["POST"])
def api_clear_jobs():
    """清空所有历史任务（done/failed）。"""
    count = _execute(
        "DELETE FROM public.hf_jobs WHERE status IN ('done', 'failed')"
    )
    logger.info("[清理] 清空 %d 条历史任务", count)
    return jsonify({"ok": True, "deleted": count})


def _fetch_channel_config(channel: str) -> dict:
    """读取频道级配置（TARGET_CATEGORY, PROJECT_FLAG, MAX_PROCESS_COUNT 等）。

    从 channel_configs 表的 config_json 中读取，
    与 pipeline-config 端点的频道配置合并逻辑一致。
    """
    config = {}
    try:
        row = _fetch_one(
            "SELECT config_json FROM public.channel_configs WHERE channel_name = %s",
            (channel,),
        )
        if row and row.get("config_json"):
            ch_config = row["config_json"]
            if isinstance(ch_config, str):
                ch_config = json.loads(ch_config)
            if isinstance(ch_config, dict):
                config.update(ch_config)
    except Exception:
        pass
    return config


@app.route("/api/seed-jobs", methods=["POST"])
def api_seed_jobs():
    """筛选 TG 缓存完整书并写入 hf_jobs 队列。

    请求体: {channel_name: "频道名", category: "可选分类筛选"}
    筛选逻辑与本机 pipeline run_pipeline() 一致：
      1. 按频道运行配置的 TARGET_CATEGORY 过滤（请求体 category 优先）
      2. 排除 tags 含 "bad" 的书
      3. 按频道运行配置的 PROJECT_FLAG 过滤 books.status（防重复处理）
      4. 仅保留所有章节均已上传 TG 的书（ONLY_TG_CACHED_BOOKS）
      5. 排除已有 pending/processing/done HF job 的书（避免重复投递）
      6. 按 MAX_PROCESS_COUNT 限制投递数量
    """
    data = request.get_json(silent=True) or {}
    channel = data.get("channel_name", "")
    req_category = data.get("category", "")
    config_overrides = data.get("config_overrides")

    if not channel:
        return jsonify({"ok": False, "error": "缺少 channel_name"}), 400

    # 读取频道级配置（TARGET_CATEGORY, PROJECT_FLAG, MAX_PROCESS_COUNT）
    ch_config = _fetch_channel_config(channel)

    # category：请求体优先，否则用 config_overrides 中的 TARGET_CATEGORY，最后用频道配置
    override_category = ""
    if config_overrides and isinstance(config_overrides, dict):
        override_category = str(config_overrides.get("TARGET_CATEGORY", "") or "").strip()
    category = req_category or override_category or ch_config.get("TARGET_CATEGORY", "") or ""
    categories = _shared_parse_category_filter(category)
    category_label = ",".join(categories)

    # PROJECT_FLAG：config_overrides 优先，频道配置次之，空时回退为频道名
    if config_overrides and isinstance(config_overrides, dict) and config_overrides.get("PROJECT_FLAG"):
        project_flag = str(config_overrides["PROJECT_FLAG"] or "").strip()
    else:
        project_flag = str(ch_config.get("PROJECT_FLAG", "") or "").strip()
    if not project_flag:
        project_flag = channel

    # MAX_PROCESS_COUNT：config_overrides 优先，频道配置次之
    if config_overrides and isinstance(config_overrides, dict) and config_overrides.get("MAX_PROCESS_COUNT") is not None:
        try:
            max_process_count = int(config_overrides["MAX_PROCESS_COUNT"] or 0)
        except (ValueError, TypeError):
            max_process_count = 0
    else:
        try:
            max_process_count = int(ch_config.get("MAX_PROCESS_COUNT", 0) or 0)
        except (ValueError, TypeError):
            max_process_count = 0

    # FORCE_REPROCESS：定时任务覆盖 > 频道配置 > 全局设置（统一由后端配置管理，中继不再单独维护）
    if config_overrides and isinstance(config_overrides, dict) and "FORCE_REPROCESS" in config_overrides:
        force_reprocess_raw = config_overrides.get("FORCE_REPROCESS")
    elif "FORCE_REPROCESS" in ch_config:
        force_reprocess_raw = ch_config.get("FORCE_REPROCESS")
    else:
        try:
            force_reprocess_raw = _fetch_global_setting("FORCE_REPROCESS")
        except Exception:
            force_reprocess_raw = None
    if isinstance(force_reprocess_raw, bool):
        force_reprocess = force_reprocess_raw
    else:
        force_reprocess = str(force_reprocess_raw or "").strip().lower() in ("true", "1", "yes", "on")

    logger.info(
        "[投递] 频道=%s category=%s project_flag=%s max_process_count=%s force_reprocess=%s",
        channel, category_label or "(全部)", project_flag, max_process_count, force_reprocess,
    )

    # ── 续跑优先：本频道 pending_resume=true 的断点书先投递，占用 MAX_PROCESS_COUNT 名额 ──
    # 仅 force_reprocess=false 时启用；按断点 updated_at 升序（FIFO），避免某本书长期排不上
    resume_books = []
    if not force_reprocess:
        try:
            state_table = str(_fetch_global_setting("BOOK_STATE_TABLE") or "").strip()
            if not re.match(r"^[A-Za-z_][A-Za-z0-9_]*$", state_table or ""):
                state_table = "book_processing_states"
            resume_limit = int(max_process_count) if max_process_count > 0 else 500
            resume_query = f"""
                SELECT b.book_id, b.book_name, b.category, b.status, b.tags
                FROM public.{state_table} s
                JOIN public.books b ON b.book_id = s.book_id
                WHERE s.project_flag = %s
                  AND COALESCE(s.pending_resume, true) = true
                  AND COALESCE(s.state_json->>'mode', '') IN ('split_upload', 'standard_upload')
                  AND b.deleted_at IS NULL
                  AND NOT (COALESCE(b.tags, ARRAY[]::text[]) @> ARRAY['bad'])
                  AND NOT (s.project_flag = ANY(
                        regexp_split_to_array(btrim(COALESCE(b.status, '')), %s)
                  ))
                  AND b.book_id NOT IN (
                      SELECT book_id FROM public.hf_jobs
                      WHERE job_type = 'tg_cache_pipeline' AND status IN ('pending', 'processing')
                        AND COALESCE(channel_name, '') = %s
                  )
                ORDER BY s.updated_at ASC
                LIMIT %s
            """
            resume_books = _fetch_all(resume_query, (project_flag, r"\s*,\s*", channel, resume_limit))
        except Exception as e:
            logger.warning("[投递] 查询续跑断点失败，跳过续跑优先: %s", e)
            resume_books = []
        if resume_books:
            logger.info(
                "[投递] 续跑优先：频道=%s 发现 %d 本待续跑断点书，优先占用本次投递名额",
                channel, len(resume_books),
            )

    # 构建查询（与本机 pipeline 的筛选逻辑一致）
    query = """
        SELECT b.book_id, b.book_name, b.category, b.status, b.tags
        FROM public.books b
        WHERE b.deleted_at IS NULL
    """
    params = []

    # category 过滤（支持多分类：TARGET_CATEGORY 用逗号/顿号/分号分隔，命中任一分类即可）
    if categories:
        query += " AND b.category = ANY(%s)"
        params.append(categories)

    # 排除 tags 含 "bad" 的书（与本机 pipeline 一致）
    query += " AND NOT (COALESCE(b.tags, ARRAY[]::text[]) @> ARRAY['bad'])"

    # TG 缓存完整过滤（与本机 pipeline 的 ONLY_TG_CACHED_BOOKS 逻辑一致）
    query += """
        AND b.book_id IN (
            SELECT book_id FROM public.audiobook_chapters
            GROUP BY book_id
            HAVING COUNT(*) = COUNT(
                CASE WHEN upload_status = 'uploaded'
                     AND telegram_file_id IS NOT NULL
                     AND telegram_file_id != ''
                THEN 1 END
            )
        )
    """

    # 排除本频道已有活跃 HF job 的书（按 (book_id, channel_name) 维度去重：
    # 同一本书可以在不同频道同时/先后处理，互不屏蔽）
    query += """
        AND b.book_id NOT IN (
            SELECT book_id FROM public.hf_jobs
            WHERE job_type = 'tg_cache_pipeline' AND status IN ('pending', 'processing')
              AND COALESCE(channel_name, '') = %s
        )
    """
    params.append(channel)

    # FORCE_REPROCESS=false 时，排除本频道已有 done HF job 的书
    if not force_reprocess:
        query += """
            AND b.book_id NOT IN (
                SELECT book_id FROM public.hf_jobs
                WHERE job_type = 'tg_cache_pipeline' AND status = 'done'
                  AND COALESCE(channel_name, '') = %s
            )
        """
        params.append(channel)

    # 续跑断点书优先占位，新书候选排除它们，避免同一 (book, channel) 重复投递
    if resume_books:
        query += " AND b.book_id <> ALL(%s)"
        params.append([str(b.get("book_id")) for b in resume_books])

    books = _fetch_all(query, params)

    # PROJECT_FLAG 过滤（Python 端，与本机 pipeline 逻辑一致）：
    # FORCE_REPROCESS=false 时，排除 books.status 已包含 PROJECT_FLAG 的书
    if not force_reprocess and project_flag:
        filtered = []
        for book in books:
            status_str = book.get("status") or ""
            # 解析 status 字段（逗号分隔的标记列表，兼容 PostgreSQL array literal）
            if status_str.startswith("{") and status_str.endswith("}"):
                inner = status_str[1:-1].strip()
                existing_flags = set(s.strip().strip('"') for s in inner.split(",")) if inner else set()
            else:
                existing_flags = set(s.strip() for s in status_str.split(",")) if status_str.strip() else set()
            if project_flag not in existing_flags:
                filtered.append(book)
        logger.info(
            "[投递] PROJECT_FLAG 过滤：%d → %d 本（排除 status 已含 '%s' 的书）",
            len(books), len(filtered), project_flag,
        )
        books = filtered

    # MAX_PROCESS_COUNT 限制投递数量：续跑断点书优先占名额，剩余名额才随机抽取新书
    if max_process_count > 0:
        remaining_slots = max(0, int(max_process_count) - len(resume_books))
        if len(books) > remaining_slots:
            import random
            random.shuffle(books)
            logger.info(
                "[投递] MAX_PROCESS_COUNT 限制：续跑 %d 本 + 新书 %d → %d 本（随机选取）",
                len(resume_books), len(books), remaining_slots,
            )
            books = books[:remaining_slots] if remaining_slots > 0 else []
        elif remaining_slots == 0:
            books = []

    inserted = 0
    for book in list(resume_books) + list(books):
        try:
            # ON CONFLICT DO NOTHING 配合部分唯一索引 uq_hf_jobs_active_book_channel:
            # 并发 seed 时同一 (book_id, channel_name) 只会留下一个活跃任务
            if config_overrides:
                written = _execute(
                    """INSERT INTO public.hf_jobs (job_type, book_id, channel_name, status, params)
                       VALUES ('tg_cache_pipeline', %s, %s, 'pending', %s)
                       ON CONFLICT DO NOTHING""",
                    (book["book_id"], channel, Jsonb(config_overrides)),
                )
            else:
                written = _execute(
                    """INSERT INTO public.hf_jobs (job_type, book_id, channel_name, status)
                       VALUES ('tg_cache_pipeline', %s, %s, 'pending')
                       ON CONFLICT DO NOTHING""",
                    (book["book_id"], channel),
                )
            inserted += int(written or 0)
        except Exception as e:
            logger.warning("插入 hf_jobs 失败 book=%s: %s", book.get("book_id"), e)

    logger.info(
        "[投递] 频道=%s category=%s 续跑 %d 本 + 新书 %d 本，写入 %d 个任务 (force_reprocess=%s, overrides=%s)",
        channel, category_label or "(全部)", len(resume_books), len(books), inserted,
        force_reprocess, bool(config_overrides),
    )
    return jsonify({
        "ok": True,
        "inserted": inserted,
        "resume_candidates": len(resume_books),
        "total_candidates": len(resume_books) + len(books),
    })


# ═══════════════════════════════════════════════════════════
# Web 管理面板
# ═══════════════════════════════════════════════════════════

@app.route("/", methods=["GET"])
def panel():
    """管理面板 HTML（需登录）。"""
    web_pwd = _effective_web_password()
    if not web_pwd:
        return Response(
            "面板密码未配置（relay_config.web_password / WEB_PASSWORD），已拒绝访问。",
            status=403,
            content_type="text/plain; charset=utf-8",
        )
    if not _is_panel_authenticated():
        return redirect("/login")

    return Response(_PANEL_HTML, content_type="text/html; charset=utf-8")


@app.route("/login", methods=["GET", "POST"])
def login():
    web_pwd = _effective_web_password()
    if not web_pwd:
        return Response(
            "面板密码未配置，无法登录。",
            status=403,
            content_type="text/plain; charset=utf-8",
        )
    if _is_panel_authenticated():
        return redirect("/")
    if request.method == "POST":
        ip = request.remote_addr or "unknown"
        if _login_rate_limited(ip):
            return Response(
                _LOGIN_HTML.replace(
                    "<form",
                    '<div style="color:#f87171;margin-bottom:10px">失败次数过多，请 5 分钟后再试</div><form',
                    1,
                ),
                status=429,
                content_type="text/html; charset=utf-8",
            )
        pwd = request.form.get("password", "")
        if pwd and hmac.compare_digest(pwd.encode("utf-8"), web_pwd.encode("utf-8")):
            _clear_login_failures(ip)
            resp = redirect("/")
            resp.set_cookie(
                "relay_auth",
                _make_panel_token(86400),
                max_age=86400,
                httponly=True,
                samesite="Lax",
                secure=_cookie_secure(),
            )
            return resp
        _record_login_failure(ip)
        return Response(
            _LOGIN_HTML.replace(
                "<form",
                '<div style="color:#f87171;margin-bottom:10px">密码错误</div><form',
                1,
            ),
            status=401,
            content_type="text/html; charset=utf-8",
        )
    return Response(_LOGIN_HTML, content_type="text/html; charset=utf-8")


_LOGIN_HTML = """<!DOCTYPE html><html><head><meta charset="utf-8">
<title>VPS 中继调度器 - 登录</title>
<style>body{font-family:sans-serif;max-width:400px;margin:80px auto;background:#1a1a2e;color:#eee}
.box{background:#16213e;padding:30px;border-radius:8px}
input{width:100%;padding:10px;margin:8px 0;box-sizing:border-box;background:#0f3460;color:#eee;border:1px solid #533483;border-radius:4px}
button{width:100%;padding:10px;background:#533483;color:#fff;border:none;border-radius:4px;cursor:pointer}
</style></head><body><div class="box">
<h2>🔐 VPS 中继调度器</h2>
<form method="post"><input type="password" name="password" placeholder="密码" autofocus>
<button type="submit">登录</button></form></div></body></html>"""


_PANEL_HTML = """<!DOCTYPE html><html lang="zh"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>HF 外包调度器</title>
<style>
*{margin:0;padding:0;box-sizing:border-box}
body{font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',sans-serif;background:#0f1117;color:#e0e0e0;padding:20px}
h1{color:#7c83fd;margin-bottom:20px}
.grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(200px,1fr));gap:15px;margin-bottom:20px}
.card{background:#1a1d29;border-radius:8px;padding:18px;border:1px solid #2a2d39}
.card h3{color:#8b8dff;font-size:13px;margin-bottom:8px;text-transform:uppercase;letter-spacing:1px}
.card .val{font-size:28px;font-weight:bold;color:#4ade80}
.card .val.red{color:#f87171}.card .val.yellow{color:#fbbf24}.card .val.blue{color:#60a5fa}
button{background:#533483;color:#fff;border:none;padding:8px 16px;border-radius:4px;cursor:pointer;margin:4px 4px 4px 0}
button:hover{background:#6b46a3}button.danger{background:#dc2626}button.success{background:#16a34a}
table{width:100%;border-collapse:collapse;margin-top:12px;background:#1a1d29;border-radius:8px;overflow:hidden}
th,td{padding:8px 12px;text-align:left;border-bottom:1px solid #2a2d39;font-size:13px}
th{background:#252836;color:#8b8dff}
.worker-ok{color:#4ade80}.worker-down{color:#f87171}
.section{background:#1a1d29;border-radius:8px;padding:18px;margin-bottom:20px;border:1px solid #2a2d39}
.section h2{color:#8b8dff;font-size:16px;margin-bottom:12px}
.url{color:#60a5fa;word-break:break-all;font-size:11px}
.tag{display:inline-block;padding:2px 8px;border-radius:3px;font-size:11px;margin:2px}
.tag.pending{background:#3b82f6}.tag.processing{background:#f59e0b;color:#000}
.tag.done{background:#22c55e}.tag.failed{background:#ef4444}
/* 调度器运行时状态 */
.sched-runtime{display:grid;grid-template-columns:repeat(auto-fill,minmax(180px,1fr));gap:12px;margin-top:12px}
.sched-item{background:#0f1117;border-radius:6px;padding:10px 14px;border:1px solid #2a2d39}
.sched-item .lbl{font-size:11px;color:#666;text-transform:uppercase;letter-spacing:0.5px;margin-bottom:4px}
.sched-item .v{font-size:14px;font-weight:bold;color:#e0e0e0}
.sched-item .v.green{color:#4ade80}.sched-item .v.red{color:#f87171}.sched-item .v.yellow{color:#fbbf24}
.sched-item .v.small{font-size:12px;font-weight:normal;word-break:break-all}
.sched-status-dot{display:inline-block;width:10px;height:10px;border-radius:50%;margin-right:6px}
.sched-status-dot.running{background:#4ade80;box-shadow:0 0 6px #4ade80;animation:pulse 2s infinite}
.sched-status-dot.stopped{background:#f87171}
@keyframes pulse{0%,100%{opacity:1}50%{opacity:0.5}}
/* HF 槽位可视化 */
.worker-cards-row{display:flex;gap:16px;flex-wrap:wrap;align-items:flex-start}
.worker-card{background:#0f1117;border:1px solid #2a2d39;border-radius:8px;padding:16px;flex:1;min-width:340px;max-width:520px}
.worker-card.offline{opacity:0.6}
.worker-header{display:flex;align-items:center;justify-content:space-between;margin-bottom:12px}
.worker-header .w-title{font-size:15px;font-weight:bold}
.worker-header .w-status{font-size:13px}
.slot-group{margin-bottom:14px}
.slot-group-title{font-size:12px;color:#8b8dff;margin-bottom:6px;display:flex;align-items:center;gap:8px}
.slot-group-title .badge{background:#2a2d39;padding:1px 8px;border-radius:10px;font-size:11px;color:#e0e0e0}
.slot-grid{display:flex;gap:8px;flex-wrap:wrap}
.slot-box{width:80px;height:70px;border-radius:6px;padding:6px;font-size:10px;display:flex;flex-direction:column;justify-content:space-between;border:2px solid}
.slot-box.idle{background:#0d2818;border-color:#16a34a;color:#4ade80}
.slot-box.busy{background:#2d2000;border-color:#f59e0b;color:#fbbf24}
.slot-box .slot-label{font-weight:bold;font-size:9px;text-transform:uppercase;opacity:0.7}
.slot-box .slot-info{font-size:9px;word-break:break-all;line-height:1.2;overflow:hidden;max-height:36px}
.worker-detail{margin-top:8px;font-size:11px;color:#aaa}
.worker-detail .progress-bar{background:#2a2d39;border-radius:4px;height:6px;margin-top:4px;overflow:hidden}
.worker-detail .progress-fill{background:#f59e0b;height:100%;border-radius:4px;transition:width .5s}
/* 配置表单 */
.cfg-row{display:flex;align-items:center;margin-bottom:10px;gap:10px}
.cfg-row label{min-width:240px;font-size:13px;color:#8b8dff}
.cfg-row input,.cfg-row textarea{flex:1;background:#0f1117;color:#e0e0e0;border:1px solid #2a2d39;border-radius:4px;padding:6px 10px;font-size:13px}
.cfg-row input:focus,.cfg-row textarea:focus{outline:none;border-color:#533483}
.cfg-row textarea{min-height:60px;resize:vertical;font-family:monospace}
.cfg-row .hint{font-size:11px;color:#666;min-width:240px;padding-top:2px}
/* Toggle switch */
.toggle{display:inline-block;vertical-align:middle;position:relative;width:44px;height:22px;background:#333;border-radius:11px;cursor:pointer;flex-shrink:0;transition:background .3s;margin-left:6px}
.toggle.on{background:#16a34a}
.toggle::after{content:'';position:absolute;top:2px;left:2px;width:18px;height:18px;background:#fff;border-radius:50%;transition:left .3s}
.toggle.on::after{left:24px}
.cfg-section-title{color:#7c83fd;font-size:14px;margin:16px 0 10px;padding-bottom:6px;border-bottom:1px solid #2a2d39}
.save-bar{position:sticky;bottom:0;background:#1a1d29;padding:12px;border-radius:8px;border:1px solid #2a2d39;margin-top:10px}
.saved-msg{color:#4ade80;font-size:13px;display:none}
.saved-msg.show{display:inline}
</style></head><body>
<h1>🛰️ HF 外包调度器</h1>

<div class="grid" id="stats"></div>

<div class="section">
  <h2>📋 调度器实时运行状态</h2>
  <div style="display:flex;align-items:center;gap:16px;margin-bottom:10px">
    <button class="success" onclick="sched('start')">启动调度</button>
    <button class="danger" onclick="sched('stop')">停止调度</button>
<button onclick="resetStuck()">重置卡住任务</button>
<button class="danger" onclick="deletePending()">删除所有待处理任务</button>
<span id="sched-status"></span>
  </div>
  <div class="sched-runtime" id="sched-runtime"></div>
</div>

<div class="section">
  <h2>🖥️ HF Worker 槽位状态</h2>
  <div style="margin-bottom:12px">
    <button class="danger" onclick="redeployAll()">🔄 重新部署全部 Worker</button>
    <span id="redeploy-result" style="margin-left:12px"></span>
  </div>
  <div id="workers" class="worker-cards-row"></div>
</div>

<div class="section">
  <h2>🐙 GitHub Actions 扩容（混合模式）</h2>
  <div style="font-size:12px;color:#999;margin-bottom:12px;line-height:1.7">
    仅当全部 HF Worker 槽位满载且待处理任务数超过阈值时，中继才会用 GitHub 账号池补足并发；<b>每个账号可单独配置 Token 与代理</b>，可随时启停 / 编辑 / 删除。
    使用前请让备用 GitHub 账号 fork 主仓库（包含 <code>gh-worker.yml</code>），并在该 fork 的 Settings → Secrets 中配置 <code>POSTGRES_DSN</code> / <code>VPS_RELAY_URL</code> / <code>RELAY_API_KEY</code>。
  </div>
  <div style="display:flex;flex-wrap:wrap;gap:16px 22px;align-items:center;margin-bottom:10px;font-size:13px">
    <span style="display:inline-flex;align-items:center;gap:8px;white-space:nowrap;line-height:22px">启用 GitHub 扩容<span class="toggle" id="cfg-gh-enabled" onclick="toggleSwitch(this)"></span></span>
    <span>排队阈值 <input type="number" id="cfg-gh-threshold" min="0" max="1000" style="width:64px;background:#0f1117;color:#eee;border:1px solid #2a2d39;border-radius:4px;padding:4px 6px"> 个</span>
    <span>全局最大并发 <input type="number" id="cfg-gh-max" min="0" max="20" style="width:64px;background:#0f1117;color:#eee;border:1px solid #2a2d39;border-radius:4px;padding:4px 6px"> 个</span>
    <span>状态轮询 <input type="number" id="cfg-gh-poll" min="10" max="300" style="width:64px;background:#0f1117;color:#eee;border:1px solid #2a2d39;border-radius:4px;padding:4px 6px"> 秒</span>
    <button class="success" onclick="saveGhCfg()">保存扩容设置</button>
    <span class="saved-msg" id="gh-cfg-msg">✅ 已保存</span>
  </div>
  <div id="gh-summary" style="font-size:12px;color:#aaa;margin-bottom:8px"></div>
  <table id="gh-accounts"><thead><tr>
    <th>名称</th><th>账号 / 仓库</th><th>工作流</th><th>代理</th><th>并发</th><th>运行中</th><th>状态</th><th>操作</th>
  </tr></thead><tbody></tbody></table>
  <div style="margin-top:10px"><button class="success" onclick="openGhForm()">+ 添加 GitHub 账号</button></div>
  <div id="gh-form" style="display:none;margin-top:12px;background:#0f1117;border:1px solid #2a2d39;border-radius:8px;padding:14px">
    <div class="cfg-row"><label>账号名称（显示 / worker_id 标签）</label><input id="gh-f-name" placeholder="如 acc1"></div>
    <div class="cfg-row"><label>GitHub 用户名（fork 仓库的 owner）</label><input id="gh-f-owner" placeholder="altuser1"></div>
    <div class="cfg-row"><label>仓库名（fork 后的仓库）</label><input id="gh-f-repo" value="yt_aduio_book_one_to_all_v2"></div>
    <div class="cfg-row"><label>工作流文件</label><input id="gh-f-workflow" value="gh-worker.yml"></div>
    <div class="cfg-row"><label>分支 ref</label><input id="gh-f-ref" value="main"></div>
    <div class="cfg-row"><label>Token（PAT）</label><input id="gh-f-token" type="password" placeholder="ghp_... 或 github_pat_..."></div>
    <div class="cfg-row"><label>独立代理（可留空 = 直连）</label><input id="gh-f-proxy" placeholder="socks5h://user:pass@ip:port 或 http://ip:port"><button type="button" onclick="ghTestFormProxy()" style="margin-left:8px">测试代理</button><span id="gh-proxy-msg" style="font-size:12px;color:#9ca3af;margin-left:8px"></span></div>
    <div class="cfg-row"><label>该账号最大并发数</label><input id="gh-f-max" type="number" min="1" max="10" value="1"></div>
    <div class="cfg-row"><label>保存后启用该账号（Secrets 配置成功后才真正接单）</label><input id="gh-f-enabled" type="checkbox" style="width:auto;transform:scale(1.2);margin-right:6px"></div>
    <div class="cfg-row"><label>备注</label><input id="gh-f-note"></div>
    <div style="margin-top:10px">
      <button class="success" onclick="saveGhAccount()">保存账号</button>
      <button onclick="closeGhForm()">取消</button>
      <span id="gh-form-msg" style="font-size:12px;color:#fbbf24;margin-left:10px"></span>
    </div>
  </div>
</div>

<div class="section">
  <h2>Worker 业绩统计</h2>
  <div style="margin-bottom:8px"><button class="danger" onclick="clearWorkerStats()">清空业绩统计</button></div>
  <table id="worker-stats"><thead><tr>
    <th>Worker ID</th><th>类型</th><th>总任务</th><th>成功</th><th>失败</th>
    <th>累计耗时</th><th>最后任务时间</th>
  </tr></thead><tbody></tbody></table>
</div>

<div class="section">
  <h2>最近任务 <span style="font-size:13px;color:#666">(最多显示10条)</span></h2>
  <div style="margin-bottom:8px"><button class="danger" onclick="clearRecentJobs()">清空历史任务</button></div>
  <table id="recent-jobs"><thead><tr>
    <th>ID</th><th>类型</th><th>书ID</th><th>频道</th><th>状态</th><th>Worker</th><th>创建时间</th><th>错误</th>
  </tr></thead><tbody></tbody></table>
</div>

<div class="section">
  <h2>⚙️ 配置管理</h2>
  <div id="config-form">

    <div class="cfg-section-title">Worker 槽位配置（动态生效，约 30 秒内同步到全部 Worker，无需重启）</div>
    <div class="cfg-row">
      <label>每 Worker 槽位（流水线/测试共享同一槽位池；0=不限制，1~16=上限，默认 2；3 台×2=6 并发实例）</label>
      <input type="number" id="cfg-worker-slots" min="0" max="16" value="2">
    </div>

    <div class="cfg-section-title">中继自身配置</div>
    <div class="cfg-row">
      <label>Worker URLs</label>
      <textarea id="cfg-worker-urls" placeholder="https://user-worker-1.hf.space,https://user-worker-2.hf.space"></textarea>
    </div>
    <div class="cfg-row">
      <label>Web 面板密码</label>
      <input type="password" id="cfg-web-password" placeholder="留空则无密码">
    </div>
    <div class="cfg-row">
      <label>调度检查间隔（秒）</label>
      <input type="number" id="cfg-check-interval" min="5" value="15">
    </div>
    <div class="cfg-row">
      <label>卡住任务超时（分钟）</label>
      <input type="number" id="cfg-stuck-timeout-m" min="1" value="15">
    </div>
    <div class="cfg-row">
      <label>清理间隔（秒）</label>
      <input type="number" id="cfg-cleanup-interval" min="60" value="600">
    </div>
    <div class="cfg-row">
      <label>随机选择空闲 Worker</label>
      <div class="toggle on" id="cfg-scheduler-random-worker" onclick="toggleSwitch(this)"></div>
    </div>

    <div class="cfg-section-title">配置说明</div>
    <div class="cfg-row">
      <div class="hint" style="min-width:auto;line-height:1.7">
        流水线行为配置（降噪 / TG 缓存 / 跳过已存在 / 强制重新处理 / YouTube 定时发布延迟与每日上限等）统一在
        <b>网页管理系统 → 全局设置 / 频道配置</b> 中维护，中继按需实时读取，不再保存副本。<br>
        卡住任务超时判定依据 Worker 每 60 秒续约的心跳，默认 15 分钟无心跳即重新入队。
      </div>
    </div>

    <div class="save-bar">
      <button class="success" onclick="saveConfig()">💾 保存配置</button>
      <button onclick="loadConfig()">↻ 重新加载</button>
      <span class="saved-msg" id="cfg-saved-msg">✅ 配置已保存</span>
    </div>
  </div>
</div>

<script>
const API = '/api';

// ── 工具函数 ──
function fmtTimeAgo(ts){
  if(!ts) return '-';
  const diff = Math.floor(Date.now()/1000 - ts);
  if(diff < 0) return '刚刚';
  if(diff < 60) return diff + '秒前';
  if(diff < 3600) return Math.floor(diff/60) + '分钟前';
  if(diff < 86400) return Math.floor(diff/3600) + '小时前';
  return Math.floor(diff/86400) + '天前';
}
function fmtDuration(secs){
  if(!secs) return '0s';
  if(secs < 60) return secs + 's';
  if(secs < 3600) return Math.floor(secs/60) + 'm' + (secs%60) + 's';
  return Math.floor(secs/3600) + 'h' + Math.floor((secs%3600)/60) + 'm';
}

async function loadStatus(){
  try{
    const r = await fetch(API+'/status');
    const d = await r.json();
    // stats
    const s = d.stats||{};
    document.getElementById('stats').innerHTML = `
      <div class="card"><h3>待处理</h3><div class="val blue">${s.pending||0}</div></div>
      <div class="card"><h3>处理中</h3><div class="val yellow">${s.processing||0}</div></div>
      <div class="card"><h3>已完成</h3><div class="val">${s.done||0}</div></div>
      <div class="card"><h3>失败</h3><div class="val red">${s.failed||0}</div></div>
    `;
    // 调度器状态
    const running = d.scheduler_running;
    document.getElementById('sched-status').innerHTML = running
      ? '<span class="worker-ok"><span class="sched-status-dot running"></span>调度器运行中</span>'
      : '<span class="worker-down"><span class="sched-status-dot stopped"></span>调度器已停止</span>';
    // 调度器运行时状态
    const sr = d.scheduler_runtime || {};
    const errAgo = sr.last_error_ts ? fmtTimeAgo(sr.last_error_ts) : '';
    document.getElementById('sched-runtime').innerHTML = `
      <div class="sched-item"><div class="lbl">运行状态</div><div class="v ${running?'green':'red'}">${running?'运行中':'已停止'}</div></div>
      <div class="sched-item"><div class="lbl">最后检查</div><div class="v small">${sr.last_check_str || '-'}</div></div>
      <div class="sched-item"><div class="lbl">待处理任务</div><div class="v yellow">${sr.last_pending ?? 0}</div></div>
      <div class="sched-item"><div class="lbl">循环次数</div><div class="v">${sr.loop_count ?? 0}</div></div>
      <div class="sched-item"><div class="lbl">触发次数</div><div class="v green">${sr.trigger_count ?? 0}</div></div>
      <div class="sched-item"><div class="lbl">重置任务数</div><div class="v">${sr.reset_count ?? 0}</div></div>
      <div class="sched-item"><div class="lbl">错误次数</div><div class="v ${sr.error_count>0?'red':''}">${sr.error_count ?? 0}</div></div>
      <div class="sched-item"><div class="lbl">最后触发</div><div class="v small">${sr.last_trigger_str || '-'}</div></div>
      <div class="sched-item"><div class="lbl">触发 Worker</div><div class="v small" style="color:#60a5fa">${sr.last_trigger_worker ? sr.last_trigger_worker.replace('https://','').replace('http://','') : '-'}</div></div>
      <div class="sched-item"><div class="lbl">最后错误</div><div class="v small ${sr.last_error?'red':''}">${sr.last_error ? (errAgo+': '+sr.last_error.substring(0,80)) : '无'}</div></div>
    `;
    // HF Worker 槽位可视化
    const workers = d.workers || [];
    if(workers.length === 0){
      document.getElementById('workers').innerHTML = '<p style="color:#666">未配置 Worker，请在下方配置管理中添加 Worker URLs</p>';
    } else {
      document.getElementById('workers').innerHTML = workers.map(w=>{
        const h = w.health || {};
        const det = w.detail || {};
        const ok = h && h.ok;
        const total = h.total_slots ?? det.pipeline?.total_slots ?? 0;
        const free = h.free_slots ?? det.pipeline?.free_slots ?? 0;
        const unlimited = ok && Number(total) === 0;
        const inUse = unlimited ? Number(h.in_use_slots ?? det.pipeline?.in_use_slots ?? 0) : total - free;
        const pInUse = Number(h.pipeline_in_use_slots ?? det.pipeline?.pipeline_in_use_slots ?? 0);
        const tInUse = Number(h.test_in_use_slots ?? det.test?.test_in_use_slots ?? 0);
        const pJob = det.pipeline?.current_job;
        const pProgress = det.pipeline?.current_progress || '';
        const tJob = det.test?.current_job;
        const tProgress = det.test?.current_progress || '';
        const batchRunning = det.pipeline?.batch_running || h.batch_running || false;
        // 统一槽位池（流水线/测试共享，不限制时不画固定格子）
        let slotsHtml = '';
        if(!unlimited){
          for(let i=0; i<total; i++){
            const busy = i < inUse;
            const jobTxt = busy
              ? (i === 0 && pJob ? 'P ' + (pJob.book_name||pJob.book_id||'') : (tJob ? 'T ' + (tJob.test_type||tJob.book_name||'测试中') : (pJob ? 'P ' + (pJob.book_name||pJob.book_id||'') : '')))
              : '';
            slotsHtml += `<div class="slot-box ${busy?'busy':'idle'}">
              <div class="slot-label">S${i+1} ${busy?'工作中':'空闲'}</div>
              <div class="slot-info">${jobTxt.substring(0,40)}</div>
            </div>`;
          }
        }
        const workerId = h.worker_id || det.worker_id || '';
        return `<div class="worker-card ${ok?'':'offline'}">
          <div class="worker-header">
            <span class="w-title">${ok?'🟢':'🔴'} ${workerId || '统一 Worker'}</span>
            <span class="w-status">${ok?'在线':'离线'}</span>
          </div>
          <div class="url" style="margin-bottom:8px">${w.url}</div>
          ${batchRunning ? '<div style="margin-bottom:8px"><span class="tag processing">批量处理中</span></div>' : ''}
          <div class="slot-group">
            <div class="slot-group-title">槽位（流水线/测试共享） ${unlimited
              ? '<span class="badge">∞ 不限制</span> <span class="badge" style="color:#4ade80">运行中 ' + inUse + '</span>'
              : '<span class="badge">' + inUse + '/' + total + ' 工作</span> <span class="badge" style="color:#4ade80">' + free + ' 空闲</span>'}
              <span class="badge" style="color:#93c5fd">流水线 ${pInUse} · 测试 ${tInUse}</span></div>
            <div class="slot-grid">${slotsHtml || (unlimited ? '<span style="color:#4ade80;font-size:12px">不限制并发（当前运行 ' + inUse + ' 个任务：流水线 ' + pInUse + ' / 测试 ' + tInUse + '）</span>' : '<span style="color:#666;font-size:12px">无槽位</span>')}</div>
          </div>
          ${(pProgress || tProgress) ? `<div class="worker-detail">
            ${pProgress ? `<div>📋 流水线进度: ${pProgress}</div>` : ''}
            ${tProgress ? `<div>🧪 测试进度: ${tProgress}</div>` : ''}
          </div>` : ''}
          <div style="margin-top:10px">
            <button onclick="trigger('${w.url}')">触发认领</button>
            <button class="danger" onclick="redeployWorker('${w.url}', this)">🔄 重新部署</button>
          </div>
        </div>`;
      }).join('');
    }
    // worker stats
    const ws = (d.worker_stats||[]).map(r=>`<tr>
      <td>${r.worker_id}</td><td>${r.worker_type||''}</td>
      <td>${r.total_jobs}</td><td>${r.success_jobs}</td><td>${r.failed_jobs}</td>
      <td>${fmtDuration(r.total_seconds)}</td><td>${r.last_job_at||''}</td></tr>`).join('');
    document.querySelector('#worker-stats tbody').innerHTML = ws;
    // recent jobs
    const rj = (d.recent_jobs||[]).map(r=>`<tr>
      <td>${r.job_id}</td><td>${r.job_type}</td><td>${(r.book_id||'').substring(0,12)}</td>
      <td>${r.channel_name||''}</td>
      <td><span class="tag ${r.status}">${r.status}</span></td>
      <td>${(r.worker_id||'').substring(0,12)}</td>
      <td>${(r.created_at||'').substring(0,19)}</td>
      <td style="max-width:200px;overflow:hidden;text-overflow:ellipsis">${(r.error_message||'').substring(0,60)}</td>
    </tr>`).join('');
    document.querySelector('#recent-jobs tbody').innerHTML = rj;
    renderGh(d.gh || {});
  }catch(e){console.error(e)}
}
async function sched(action){
  await fetch(API+'/scheduler/'+action,{method:'POST'}); loadStatus();
}
async function resetStuck(){
const r=await fetch(API+'/reset-stuck',{method:'POST'}); const d=await r.json();
alert('重置了 '+d.reset+' 个任务'); loadStatus();
}
async function deletePending(){
if(!confirm('确认删除所有待处理（pending）任务？此操作不可撤销。'))return;
const r=await fetch(API+'/delete-pending',{method:'POST'}); const d=await r.json();
alert('删除了 '+d.deleted+' 个任务'); loadStatus();
}
async function clearWorkerStats(){
if(!confirm('确认清空所有 Worker 业绩统计？此操作不可撤销。'))return;
const r=await fetch(API+'/clear-worker-stats',{method:'POST'}); const d=await r.json();
alert('清空了 '+d.deleted+' 条记录'); loadStatus();
}
async function clearRecentJobs(){
if(!confirm('确认清空所有历史任务（done/failed）？此操作不可撤销。'))return;
const r=await fetch(API+'/clear-jobs',{method:'POST'}); const d=await r.json();
alert('清空了 '+d.deleted+' 条任务'); loadStatus();
}
async function trigger(url){
  await fetch(API+'/trigger',{method:'POST',headers:{'Content-Type':'application/json'},
    body:JSON.stringify({worker_url:url})}); loadStatus();
}
async function redeployWorker(url, btn){
  if(!confirm('确认重新部署该 Worker？\\n容器将退出并自动重启，启动时从 GitHub 拉取最新代码。'))return;
  btn.disabled=true; btn.textContent='部署中...';
  try{
    const r=await fetch(API+'/redeploy-worker',{method:'POST',headers:{'Content-Type':'application/json'},
      body:JSON.stringify({worker_url:url})});
    const d=await r.json();
    if(d.ok){alert('✅ '+d.message);}else{alert('❌ 失败: '+(d.error||'未知错误'));}
  }catch(e){alert('❌ 请求失败: '+e.message);}
  btn.disabled=false; btn.textContent='🔄 重新部署';
}
async function redeployAll(){
  if(!confirm('确认重新部署所有 Worker？\\n所有容器将退出并自动重启。'))return;
  const el=document.getElementById('redeploy-result');
  el.textContent='⏳ 正在发送...';
  try{
    const r=await fetch(API+'/redeploy-all',{method:'POST'});
    const d=await r.json();
    if(d.ok){
      const ok=d.results.filter(r=>r.ok).length;
      const fail=d.results.filter(r=>!r.ok).length;
      el.innerHTML=`<span style="color:#4ade80">✅ ${ok} 成功</span>${fail?`<span style="color:#f87171"> ❌ ${fail} 失败</span>`:''}`;
      if(fail) alert('部分失败:\\n'+d.results.filter(r=>!r.ok).map(r=>r.url+': '+(r.error||'')).join('\\n'));
    }else{el.innerHTML='<span style="color:#f87171">❌ '+d.error+'</span>';}
  }catch(e){el.innerHTML='<span style="color:#f87171">❌ '+e.message+'</span>';}
  setTimeout(()=>el.textContent='', 10000);
}

// ── 配置管理 ──
function toggleSwitch(el){
  el.classList.toggle('on');
}
async function loadConfig(){
  try{
    const r = await fetch(API+'/config');
    const d = await r.json();
    // worker_urls
    const urls = Array.isArray(d.worker_urls) ? d.worker_urls.join(',\\n') : (d.worker_urls||'');
    document.getElementById('cfg-worker-urls').value = urls;
    // 敏感字段
    document.getElementById('cfg-web-password').value = d.web_password || '';
    // 数值字段
    document.getElementById('cfg-worker-slots').value = d.worker_slots ?? 2;
    document.getElementById('cfg-check-interval').value = d.check_interval ?? 15;
    document.getElementById('cfg-stuck-timeout-m').value = d.stuck_timeout_m ?? 15;
    document.getElementById('cfg-cleanup-interval').value = d.cleanup_interval ?? 600;
    // 布尔字段
    setToggle('cfg-scheduler-random-worker', d.scheduler_random_worker);
  }catch(e){console.error('loadConfig error:', e)}
}
function setToggle(id, val){
  const el = document.getElementById(id);
  if(val) el.classList.add('on'); else el.classList.remove('on');
}
function getToggle(id){
  return document.getElementById(id).classList.contains('on');
}
function _parseSlotInput(id, fallback){
  const n = parseInt(document.getElementById(id).value, 10);
  if(!Number.isFinite(n)) return fallback;
  return Math.max(0, Math.min(16, n));
}
async function saveConfig(){
  const data = {
    worker_urls: document.getElementById('cfg-worker-urls').value,
    web_password: document.getElementById('cfg-web-password').value,
    worker_slots: _parseSlotInput('cfg-worker-slots', 2),
    check_interval: parseInt(document.getElementById('cfg-check-interval').value) || 15,
    stuck_timeout_m: parseInt(document.getElementById('cfg-stuck-timeout-m').value) || 15,
    cleanup_interval: parseInt(document.getElementById('cfg-cleanup-interval').value) || 600,
    scheduler_random_worker: getToggle('cfg-scheduler-random-worker'),
  };
  try{
    const r = await fetch(API+'/config',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(data)});
    const d = await r.json();
    if(d.ok){
      const msg = document.getElementById('cfg-saved-msg');
      msg.classList.add('show');
      setTimeout(()=>msg.classList.remove('show'), 3000);
      loadConfig(); // 重新加载（脱敏后的值）
    } else {
      alert('保存失败: '+(d.error||'未知错误'));
    }
  }catch(e){alert('保存失败: '+e.message)}
}

// ── GitHub Actions 扩容账号池 ──
let ghAccountsCache = [];
let ghEditingId = null;
function escHtml(s){
  return String(s==null?'':s).replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;').replace(/"/g,'&quot;');
}
function setIfIdle(id, val){
  const el = document.getElementById(id);
  if(!el || el === document.activeElement) return;
  if(el.classList.contains('toggle')){
    if(val) el.classList.add('on'); else el.classList.remove('on');
  } else {
    el.value = val;
  }
}
function renderGh(gh){
  try{
    gh = gh || {};
    ghAccountsCache = gh.accounts || [];
    setIfIdle('cfg-gh-enabled', !!gh.enabled);
    setIfIdle('cfg-gh-threshold', gh.backlog_threshold ?? 6);
    setIfIdle('cfg-gh-max', gh.max_concurrent ?? 4);
    setIfIdle('cfg-gh-poll', gh.poll_interval ?? 20);
    const sum = document.getElementById('gh-summary');
    if(sum){
      let html = '当前 GitHub 运行中 <b style="color:#60a5fa">' + (gh.in_progress_total ?? 0) + '</b> 个 · 累计派发 <b>' + (gh.dispatch_count ?? 0) + '</b> 次';
      if(gh.last_dispatch_str){
        html += ' · 最近派发 ' + escHtml(gh.last_dispatch_str) + '（' + escHtml(gh.last_dispatch_account || '-') + '）';
      }
      if(!gh.enabled){
        html += ' · <span style="color:#fbbf24">扩容未启用</span>';
      }
      sum.innerHTML = html;
    }
    const tb = document.querySelector('#gh-accounts tbody');
    if(!tb) return;
    tb.innerHTML = ghAccountsCache.map(a=>{
      const tokenState = a.token_ok === false
        ? '<span style="color:#f87171">Token/仓库异常</span>'
        : (a.token_ok ? '<span class="worker-ok">正常</span>' : '<span style="color:#888">未检测</span>');
      const err = a.last_error
        ? '<br><small style="color:#f87171" title="' + escHtml(a.last_error) + '">' + escHtml(String(a.last_error).substring(0,48)) + '</small>'
        : '';
      const note = a.note ? '<br><small style="color:#888">' + escHtml(a.note) + '</small>' : '';
      const disabled = a.enabled ? '' : '<br><small style="color:#888">已停用</small>';
      const secState = a.secrets_ready === true ? '<br><small style="color:#4ade80">Secrets ✓</small>'
        : (a.secrets_ready === false ? '<br><small style="color:#f87171">Secrets 未就绪</small>' : '<br><small style="color:#fbbf24">Secrets 未确认</small>');
      return `<tr>
        <td>${escHtml(a.name)}${note}</td>
        <td>${escHtml(a.owner)}/${escHtml(a.repo)}</td>
        <td><small>${escHtml(a.workflow || '')}<br>@${escHtml(a.ref || 'main')}</small></td>
        <td style="font-size:11px">${a.proxy_masked ? escHtml(a.proxy_masked) : '直连'}</td>
        <td>${a.max_concurrent}</td>
        <td>${a.in_progress}/${a.max_concurrent}</td>
        <td>${tokenState}${secState}${disabled}${err}</td>
        <td>
          <button onclick="ghToggle('${a.id}')">${a.enabled ? '停用' : '启用'}</button>
          <button onclick="openGhForm('${a.id}')">编辑</button>
          <button onclick="ghTest('${a.id}')">测试</button>
          <button onclick="ghTestProxy('${a.id}')">测试代理</button>
          <button onclick="ghSetupSecrets('${a.id}')">配置Secrets</button>
          <button onclick="ghDispatch('${a.id}')">手动派发</button>
          <button class="danger" onclick="ghDelete('${a.id}')">删除</button>
        </td></tr>`;
    }).join('') || '<tr><td colspan="8" style="color:#666">尚未添加 GitHub 账号。请先让备用账号 fork 主仓库，再在此添加（每个账号独立 Token 与代理）。</td></tr>';
  }catch(e){ console.error('renderGh error', e); }
}
async function saveGhCfg(){
  const data = {
    gh_enabled: document.getElementById('cfg-gh-enabled').classList.contains('on'),
    gh_backlog_threshold: parseInt(document.getElementById('cfg-gh-threshold').value, 10) || 0,
    gh_max_concurrent: parseInt(document.getElementById('cfg-gh-max').value, 10) || 0,
    gh_poll_interval: parseInt(document.getElementById('cfg-gh-poll').value, 10) || 20,
  };
  try{
    const r = await fetch(API + '/config', {method:'POST', headers:{'Content-Type':'application/json'}, body: JSON.stringify(data)});
    const d = await r.json();
    if(d.ok){
      const msg = document.getElementById('gh-cfg-msg');
      msg.classList.add('show');
      setTimeout(function(){ msg.classList.remove('show'); }, 3000);
      loadStatus();
    } else {
      alert('保存失败: ' + (d.error || '未知错误'));
    }
  }catch(e){ alert('保存失败: ' + e.message); }
}
function openGhForm(id){
  ghEditingId = id || null;
  const acc = id ? (ghAccountsCache.find(function(x){ return x.id === id; }) || {}) : {};
  document.getElementById('gh-f-name').value = acc.name || '';
  document.getElementById('gh-f-owner').value = acc.owner || '';
  document.getElementById('gh-f-repo').value = acc.repo || 'yt_aduio_book_one_to_all_v2';
  document.getElementById('gh-f-workflow').value = acc.workflow || 'gh-worker.yml';
  document.getElementById('gh-f-ref').value = acc.ref || 'main';
  const tok = document.getElementById('gh-f-token');
  tok.value = '';
  tok.placeholder = id ? ('留空保持不变（当前 ' + (acc.token_masked || '***') + '）') : 'ghp_... 或 github_pat_...';
  document.getElementById('gh-f-proxy').value = acc.proxy_masked || '';
  document.getElementById('gh-f-max').value = acc.max_concurrent || 1;
  document.getElementById('gh-f-enabled').checked = id ? !!acc.enabled : false;
  document.getElementById('gh-f-note').value = acc.note || '';
  document.getElementById('gh-form-msg').textContent = '';
  var pm = document.getElementById('gh-proxy-msg'); if(pm) pm.textContent = '';
  document.getElementById('gh-form').style.display = 'block';
}
function closeGhForm(){
  ghEditingId = null;
  document.getElementById('gh-form').style.display = 'none';
}
async function saveGhAccount(){
  const body = {
    name: document.getElementById('gh-f-name').value.trim(),
    owner: document.getElementById('gh-f-owner').value.trim(),
    repo: document.getElementById('gh-f-repo').value.trim(),
    workflow: document.getElementById('gh-f-workflow').value.trim(),
    ref: document.getElementById('gh-f-ref').value.trim(),
    max_concurrent: parseInt(document.getElementById('gh-f-max').value, 10) || 1,
    enabled: document.getElementById('gh-f-enabled').checked,
    auto_secrets: true,
    note: document.getElementById('gh-f-note').value.trim(),
  };
  const tok = document.getElementById('gh-f-token').value.trim();
  if(tok) body.token = tok;
  const proxy = document.getElementById('gh-f-proxy').value.trim();
  if(!(ghEditingId && proxy.indexOf('***') >= 0)) body.proxy = proxy;
  const url = ghEditingId ? (API + '/gh-accounts/' + ghEditingId) : (API + '/gh-accounts');
  try{
    const r = await fetch(url, {method:'POST', headers:{'Content-Type':'application/json'}, body: JSON.stringify(body)});
    const d = await r.json();
    if(!d.ok){
      document.getElementById('gh-form-msg').textContent = '❌ ' + (d.error || '保存失败');
      return;
    }
    if(d.secrets){
      if(d.secrets.ok){
        closeGhForm();
        loadStatus();
        return;
      }
      var fails = (d.secrets.results || []).filter(function(x){ return !x.ok; }).map(function(x){ return x.name + ': ' + (x.error || x.code); });
      var msg = '⚠️ 账号已保存，但 Secrets 自动写入失败：\\n' + (d.secrets.error || fails.join('；') || '未知错误');
      if(d.secrets.forced_disabled) msg += '\\n\\n账号已自动保持停用（避免未配好 Secrets 就派发失败）；可在账号行点“配置Secrets”重试。';
      alert(msg);
    }
    closeGhForm();
    loadStatus();
  }catch(e){ document.getElementById('gh-form-msg').textContent = '❌ ' + e.message; }
}
async function ghToggle(id){
  const a = ghAccountsCache.find(function(x){ return x.id === id; });
  if(!a) return;
  if(!a.enabled && a.secrets_ready === false){
    if(!confirm('该账号 Secrets 尚未就绪，启用后也不会接单（派发前会被拦截）。建议先点“配置Secrets”。仍要启用？')) return;
  }
  try{
    const r = await fetch(API + '/gh-accounts/' + id, {method:'POST', headers:{'Content-Type':'application/json'}, body: JSON.stringify({enabled: !a.enabled, auto_secrets: false})});
    const d = await r.json();
    if(!d.ok) alert('操作失败: ' + (d.error || ''));
    loadStatus();
  }catch(e){ alert('操作失败: ' + e.message); }
}
async function ghDelete(id){
  if(!confirm('确认删除该 GitHub 账号？删除后不再向它派发任务。')) return;
  try{
    const r = await fetch(API + '/gh-accounts/' + id, {method:'DELETE'});
    const d = await r.json();
    if(!d.ok) alert('删除失败: ' + (d.error || ''));
    loadStatus();
  }catch(e){ alert('删除失败: ' + e.message); }
}
async function ghTest(id){
  try{
    const r = await fetch(API + '/gh-accounts/' + id + '/test', {method:'POST'});
    const d = await r.json();
    if(d.ok){
      const u = d.user || {}; const rp = d.repo || {}; const wf = d.workflow || {};
      var missTxt = (d.secrets && d.secrets.readable && (d.secrets.missing || []).length)
        ? ('\\n\\n⚠️ 缺少 Secrets: ' + d.secrets.missing.join('、') + '（可点“配置Secrets”自动补齐）')
        : ((d.secrets && d.secrets.readable) ? '\\n\\nSecrets 已齐全' : '\\n\\n（Token 未开通 Secrets 读取权限，无法检查 Secrets）');
      alert('✅ 连接成功；账号: ' + (u.login || '') + '；仓库: ' + (rp.full_name || '') + '（fork=' + rp.fork + '）；工作流: ' + (wf.name || '') + ' [' + (wf.state || '') + ']' + missTxt);
    } else {
      const errs = d.errors || [d.error || '未知错误'];
      alert('❌ 测试失败：' + errs.join('；'));
    }
    loadStatus();
  }catch(e){ alert('❌ 请求失败: ' + e.message); }
}
async function ghTestProxy(id){
  var btn = event && event.target;
  if(btn){ btn.disabled = true; btn.textContent = '测试中…'; }
  try{
    const r = await fetch(API + '/gh-accounts/' + id + '/test-proxy', {method:'POST', headers:{'Content-Type':'application/json'}, body:'{}'});
    const d = await r.json();
    if(d.ok){
      alert('✅ 代理连通\\n方式: ' + (d.mode === 'proxy' ? '代理 ' + (d.proxy_masked || '') : '直连（未配置代理）') + '\\n出口 IP: ' + (d.egress_ip || '-') + '\\n耗时: ' + (d.latency_ms != null ? d.latency_ms + ' ms' : '-') + '\\nGitHub API: HTTP ' + d.github_code + (d.github_login ? '，账号 ' + d.github_login : ''));
    } else {
      alert('❌ 代理测试失败（' + (d.proxy_masked || '直连') + '）:\\n' + (d.errors || [d.error || '未知错误']).join('\\n'));
    }
  }catch(e){ alert('❌ 请求失败: ' + e.message); }
  finally{ if(btn){ btn.disabled = false; btn.textContent = '测试代理'; } }
}
async function ghTestFormProxy(){
  const raw = document.getElementById('gh-f-proxy').value.trim();
  const msg = document.getElementById('gh-proxy-msg');
  msg.style.color = '#9ca3af'; msg.textContent = '测试中…';
  try{
    var url, body;
    if(ghEditingId && (raw === '' || raw.indexOf('***') >= 0)){
      url = API + '/gh-accounts/' + ghEditingId + '/test-proxy'; body = {};
    } else {
      url = API + '/gh-proxy-check'; body = { proxy: raw };
    }
    const r = await fetch(url, {method:'POST', headers:{'Content-Type':'application/json'}, body: JSON.stringify(body)});
    const d = await r.json();
    if(d.ok){
      msg.style.color = '#4ade80';
      msg.textContent = '✅ ' + (d.mode === 'proxy' ? '代理通' : '直连通') + ' · 出口 ' + (d.egress_ip || '-') + ' · ' + (d.latency_ms != null ? d.latency_ms + 'ms' : '-');
    } else {
      msg.style.color = '#f87171';
      msg.textContent = '❌ ' + (d.error || (d.errors || []).join('；') || '不通');
    }
  }catch(e){ msg.style.color = '#f87171'; msg.textContent = '❌ ' + e.message; }
}
async function ghSetupSecrets(id){
  if(!confirm('将用该账号 Token 自动向仓库写入 POSTGRES_DSN / VPS_RELAY_URL / RELAY_API_KEY 三个 Secrets（需 Token 具备 Secrets: Read and write）。继续？')) return;
  try{
    const r = await fetch(API + '/gh-accounts/' + id + '/setup-secrets', {method:'POST', headers:{'Content-Type':'application/json'}, body:'{}'});
    const d = await r.json();
    if(d.ok){
      const v = d.values || {};
      alert('✅ 已写入并校验：' + (d.present || []).join('、') + '\\n\\nPOSTGRES_DSN: ' + (v.POSTGRES_DSN || '') + '\\nVPS_RELAY_URL: ' + (v.VPS_RELAY_URL || '') + '\\nRELAY_API_KEY: ' + (v.RELAY_API_KEY || ''));
    } else {
      const fails = (d.results || []).filter(function(x){ return !x.ok; }).map(function(x){ return x.name + ': ' + (x.error || x.code); });
      alert('❌ ' + (d.error || ('写入失败：' + fails.join('；') + ((d.missing || []).length ? '\\n缺失: ' + d.missing.join('、') : ''))));
    }
    loadStatus();
  }catch(e){ alert('❌ 请求失败: ' + e.message); }
}
async function ghDispatch(id){
  if(!confirm('确认立即向该账号派发一次 GitHub Actions 工作流（会真实认领并处理一条队列任务）？')) return;
  try{
    const r = await fetch(API + '/gh-accounts/' + id + '/dispatch', {method:'POST', headers:{'Content-Type':'application/json'}, body: JSON.stringify({job_id:'0', job_type:'tg_cache_pipeline'})});
    const d = await r.json();
    if(d.ok) alert('✅ ' + (d.message || '已派发'));
    else alert('❌ 派发失败: ' + (d.error || ''));
    loadStatus();
  }catch(e){ alert('❌ 请求失败: ' + e.message); }
}

loadStatus(); setInterval(loadStatus,5000); loadConfig();
</script>
</body></html>"""


# ═══════════════════════════════════════════════════════════
# 启动
# ═══════════════════════════════════════════════════════════

if __name__ == "__main__":
    # 如果配置了调度器自动启动
    if os.environ.get("AUTO_START_SCHEDULER", "1") == "1":
        start_scheduler()
    app.run(host="0.0.0.0", port=WEB_PORT, debug=False, threaded=True)
