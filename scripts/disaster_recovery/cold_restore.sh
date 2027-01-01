#!/usr/bin/env bash
# ═══════════════════════════════════════════════════════════════
# 整站冷恢复 — 新 VPS 上从 Backblaze B2 备份一键重建站点
# ═══════════════════════════════════════════════════════════════
# 适用场景：源 VPS 完全损毁/重装，只剩 GitHub 代码和 B2 上的备份。
# 脚本在「新 VPS」上运行（已 git clone 本仓库）：
#   1. 预检 Docker / Compose / python3 / 磁盘
#   2. 建 venv 安装 supabase_backup 依赖（boto3、paramiko）
#   3. 写入/补齐 supabase_backup/.env（B2 凭据 + 本机 SSH 信息）
#   4. 选最新备份（或 --backup-id 指定）并取回 .env
#   5. 先启动 PostgreSQL
#   6. 用 restore.py 全量还原（单事务 + 行数校验）+ 恢复配置
#      .env / docker-compose.yml / relay_config.json
#   7. 写入新 BASE_URL 并执行 git-server-deploy.sh 部署全部服务
#   8. 把 global_settings 的 VPS_HOST/VPS_PASS 更新为新机，做健康检查
#
# 用法：
#   bash scripts/disaster_recovery/cold_restore.sh \
#     --b2-endpoint s3.us-east-005.backblazeb2.com \
#     --b2-key-id <KEY_ID> --b2-key <APP_KEY> \
#     --b2-bucket 20293434-audiobook-backups \
#     --vps-pass '<新 VPS root 密码>' \
#     --public-ip <新 VPS 公网 IP>
#
# 以上参数也可用同名环境变量提供，或预先写入 supabase_backup/.env；
# 已存在的值不传则沿用文件里的内容。
# ═══════════════════════════════════════════════════════════════

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
cd "$PROJECT_ROOT"

# ─── 输出 ───
info()  { echo -e "\033[36m[INFO]\033[0m $*"; }
ok()    { echo -e "\033[32m[OK]\033[0m $*"; }
warn()  { echo -e "\033[33m[WARN]\033[0m $*"; }
error() { echo -e "\033[31m[ERROR]\033[0m $*"; }
die()   { error "$*"; exit 1; }

# ─── 默认参数（可用环境变量预置）───
BACKUP_ID="${BACKUP_ID:-}"
BASE_URL="${BASE_URL:-}"
PUBLIC_IP="${PUBLIC_IP:-}"
B2_ENDPOINT="${B2_ENDPOINT:-}"
B2_ACCESS_KEY_ID="${B2_ACCESS_KEY_ID:-}"
B2_SECRET_ACCESS_KEY="${B2_SECRET_ACCESS_KEY:-}"
B2_BUCKET="${B2_BUCKET:-}"
VPS_PASS="${VPS_PASS:-}"
SKIP_DEPLOY=false
ASSUME_YES=false

usage() {
    cat <<'EOF'
整站冷恢复（B2 → 新 VPS）

用法: bash scripts/disaster_recovery/cold_restore.sh [选项]

选项:
  --backup-id <ID>         指定 B2 备份目录（YYYYMMDD_HHMMSS，默认最新）
  --base-url <URL>         新站点访问地址（默认 http://<公网IP>:59386）
  --public-ip <IP>         新 VPS 公网 IP（默认取 hostname -I 第一个地址）
  --b2-endpoint <URL>      B2 S3 Endpoint
  --b2-key-id <KEY_ID>     B2 Application Key ID
  --b2-key <APP_KEY>       B2 Application Key
  --b2-bucket <NAME>       B2 Bucket 名称
  --vps-pass <PASS>        新 VPS root 密码（restore 通过 SSH 127.0.0.1 本机执行）
  --skip-deploy            只恢复数据库与配置，不构建启动服务
  --yes, -y                跳过确认
  -h, --help               显示帮助

说明:
  - 在「新 VPS」的项目根目录（/root/audiobook）运行；需 Docker + Compose + python3 + git
  - 恢复会覆盖本机现有数据库，请确认是本机为新机或数据可丢弃
  - 若新 VPS 禁止 root 密码 SSH 登录，请先允许，或改在本机运行 restore.py（VPS_HOST 填新 IP）
EOF
}

while [ $# -gt 0 ]; do
    case "$1" in
        --backup-id)          [ $# -ge 2 ] || die "--backup-id 需要参数"; BACKUP_ID="$2"; shift 2 ;;
        --base-url)           [ $# -ge 2 ] || die "--base-url 需要参数"; BASE_URL="$2"; shift 2 ;;
        --public-ip)          [ $# -ge 2 ] || die "--public-ip 需要参数"; PUBLIC_IP="$2"; shift 2 ;;
        --b2-endpoint)        [ $# -ge 2 ] || die "--b2-endpoint 需要参数"; B2_ENDPOINT="$2"; shift 2 ;;
        --b2-key-id)          [ $# -ge 2 ] || die "--b2-key-id 需要参数"; B2_ACCESS_KEY_ID="$2"; shift 2 ;;
        --b2-key)             [ $# -ge 2 ] || die "--b2-key 需要参数"; B2_SECRET_ACCESS_KEY="$2"; shift 2 ;;
        --b2-bucket)          [ $# -ge 2 ] || die "--b2-bucket 需要参数"; B2_BUCKET="$2"; shift 2 ;;
        --vps-pass)           [ $# -ge 2 ] || die "--vps-pass 需要参数"; VPS_PASS="$2"; shift 2 ;;
        --skip-deploy)        SKIP_DEPLOY=true; shift ;;
        --yes|-y)             ASSUME_YES=true; shift ;;
        -h|--help)            usage; exit 0 ;;
        *)                    die "未知参数: $1（--help 查看用法）" ;;
    esac
done

echo "═══════════════════════════════════════════════════"
echo "  整站冷恢复（B2 → 新 VPS）"
echo "  时间: $(date '+%Y-%m-%d %H:%M:%S')"
echo "  路径: ${PROJECT_ROOT}"
echo "═══════════════════════════════════════════════════"

# ─── 1. 预检 ───
echo ""
echo "[1/8] 预检环境..."
command -v docker >/dev/null 2>&1 || die "未找到 docker，请先安装 Docker"
docker info >/dev/null 2>&1 || die "Docker 服务不可用（需 root 或 docker 权限）"
if docker compose version >/dev/null 2>&1; then
    DC="docker compose"
elif command -v docker-compose >/dev/null 2>&1; then
    DC="docker-compose"
else
    die "未找到 docker compose，请安装 Docker Compose 插件"
fi
command -v python3 >/dev/null 2>&1 || die "未找到 python3"
command -v git >/dev/null 2>&1 || die "未找到 git"
[ -f docker-compose.yml ] || die "请在项目根目录（git clone 后的仓库）内运行此脚本"
[ -f supabase_backup/restore.py ] || die "缺少 supabase_backup/restore.py，请确认代码完整（git pull 最新 main）"

AVAIL_KB=$(df -Pk "$PROJECT_ROOT" | awk 'NR==2{print $4}')
if [ "${AVAIL_KB:-0}" -lt 3000000 ]; then
    warn "当前分区可用磁盘不足 3GB（可用 ${AVAIL_KB:-0}KB），304MB 备份下载 + 临时文件可能空间紧张"
fi
if [ -n "$(docker volume ls -q 2>/dev/null | grep -E 'postgres_data$' || true)" ]; then
    warn "检测到本机已有 PostgreSQL 数据卷；继续将覆盖现有数据库！"
fi
ok "预检通过（${DC}）"

# ─── 2. 依赖 ───
echo ""
echo "[2/8] 准备备份恢复依赖..."
VENV_DIR="${PROJECT_ROOT}/.venv"
if [ ! -x "$VENV_DIR/bin/python" ]; then
    if ! python3 -m venv "$VENV_DIR" 2>/dev/null; then
        die "python3-venv 不可用，请先安装（如 apt-get install -y python3-venv）"
    fi
fi
"$VENV_DIR/bin/pip" install -q --disable-pip-version-check -r supabase_backup/requirements.txt \
    || die "安装 supabase_backup 依赖（boto3/paramiko）失败，请检查网络/pip"
ok "依赖就绪"

# ─── 3. supabase_backup/.env 配置 ───
echo ""
echo "[3/8] 写入/补齐连接配置（supabase_backup/.env）..."
SB_ENV="supabase_backup/.env"
if [ ! -f "$SB_ENV" ]; then
    ( umask 077; : > "$SB_ENV" )
fi
chmod 600 "$SB_ENV"

set_env_kv() {
    "$VENV_DIR/bin/python" - "$1" "$2" "$3" <<'PY'
import pathlib, sys
key, val, path = sys.argv[1], sys.argv[2], pathlib.Path(sys.argv[3])
lines = path.read_text(encoding="utf-8").splitlines() if path.exists() else []
out, found = [], False
for line in lines:
    if not line.lstrip().startswith("#") and "=" in line and line.split("=", 1)[0].strip() == key:
        out.append(f"{key}={val}")
        found = True
    else:
        out.append(line)
if not found:
    out.append(f"{key}={val}")
path.write_text("\n".join(out) + "\n", encoding="utf-8")
PY
}

get_env_kv() {
    "$VENV_DIR/bin/python" - "$1" "$2" <<'PY'
import pathlib, sys
key, path = sys.argv[1], pathlib.Path(sys.argv[2])
if path.exists():
    for line in path.read_text(encoding="utf-8").splitlines():
        if not line.lstrip().startswith("#") and "=" in line:
            k, _, v = line.partition("=")
            if k.strip() == key:
                print(v.strip())
                break
PY
}

if [ -n "$B2_ENDPOINT" ]; then         set_env_kv B2_ENDPOINT "$B2_ENDPOINT" "$SB_ENV"; fi
if [ -n "$B2_ACCESS_KEY_ID" ]; then    set_env_kv B2_ACCESS_KEY_ID "$B2_ACCESS_KEY_ID" "$SB_ENV"; fi
if [ -n "$B2_SECRET_ACCESS_KEY" ]; then set_env_kv B2_SECRET_ACCESS_KEY "$B2_SECRET_ACCESS_KEY" "$SB_ENV"; fi
if [ -n "$B2_BUCKET" ]; then           set_env_kv B2_BUCKET "$B2_BUCKET" "$SB_ENV"; fi
if [ -n "$VPS_PASS" ]; then            set_env_kv VPS_PASS "$VPS_PASS" "$SB_ENV"; fi

# 本机 SSH 自连参数（restore.py 通过 SSH 127.0.0.1 在本机 docker exec）
set_env_kv VPS_HOST "127.0.0.1" "$SB_ENV"
set_env_kv VPS_PORT "22" "$SB_ENV"
set_env_kv VPS_USER "root" "$SB_ENV"
set_env_kv VPS_CONTAINER "audiobook_postgres" "$SB_ENV"
set_env_kv VPS_DB_USER "audiobook_app" "$SB_ENV"
set_env_kv VPS_DB_NAME "audiobook" "$SB_ENV"
set_env_kv VPS_PROJECT_DIR "$PROJECT_ROOT" "$SB_ENV"
set_env_kv VPS_SNAPSHOT_DIR "/root/audiobook_restore_snapshots" "$SB_ENV"

MISSING=""
for k in B2_ENDPOINT B2_ACCESS_KEY_ID B2_SECRET_ACCESS_KEY B2_BUCKET VPS_PASS; do
    if [ -z "$(get_env_kv "$k" "$SB_ENV")" ]; then
        MISSING="$MISSING $k"
    fi
done
if [ -n "$MISSING" ]; then
    die "缺少必需配置:${MISSING}（用参数/环境变量提供，或预先写入 supabase_backup/.env）"
fi

# 验证 SSH 自连（失败时在启动数据库前中止）
if ! "$VENV_DIR/bin/python" - <<'PY'
import sys
sys.path.insert(0, "supabase_backup")
from common import ssh_connect
c = ssh_connect()
c.close()
print("  SSH 自连 127.0.0.1 OK")
PY
then
    die "SSH 自连失败：请允许新 VPS 的 root 密码 SSH 登录；或改在你本机运行 restore.py（VPS_HOST 填新 VPS 公网 IP）"
fi
ok "连接配置就绪"

# 公网 IP / BASE_URL
if [ -z "$PUBLIC_IP" ]; then
    PUBLIC_IP="$(hostname -I 2>/dev/null | awk '{print $1}')"
fi
[ -n "$PUBLIC_IP" ] || PUBLIC_IP="127.0.0.1"
if [ -z "$BASE_URL" ]; then
    BASE_URL="http://${PUBLIC_IP}:59386"
fi

# ─── 4. 选择备份并取回 .env ───
echo ""
echo "[4/8] 选择备份并取回 .env..."
if [ -z "$BACKUP_ID" ]; then
    BACKUP_ID="$("$VENV_DIR/bin/python" supabase_backup/restore.py list 2>/dev/null \
        | sed -n 's/^[[:space:]]*\[0\][[:space:]]\{1,\}\([0-9]\{8\}_[0-9]\{6\}\).*/\1/p' \
        | head -1)"
fi
[ -n "$BACKUP_ID" ] || die "无法读取 B2 备份列表，请检查 B2 配置与网络"
case "$BACKUP_ID" in
    [0-9][0-9][0-9][0-9][0-9][0-9][0-9][0-9]_[0-9][0-9][0-9][0-9][0-9][0-9]) ;;
    *) die "备份 ID 格式非法: ${BACKUP_ID}（应为 YYYYMMDD_HHMMSS）" ;;
esac
info "使用备份: ${BACKUP_ID}"

TS="$(date +%Y%m%d_%H%M%S)"
if [ -f .env ]; then
    cp -p .env ".env.bak_${TS}"
    warn "已备份现有 .env → .env.bak_${TS}"
fi

if ! "$VENV_DIR/bin/python" - "$BACKUP_ID" <<'PY'
import pathlib, sys
sys.path.insert(0, "supabase_backup")
from common import download_from_b2
folder = sys.argv[1]
data = download_from_b2(f"{folder}/.env")
if not data:
    sys.exit(1)
pathlib.Path(".env").write_bytes(data)
for key in (b"POSTGRES_PASSWORD", b"SECRET_KEY", b"APP_PASSWORD", b"RELAY_API_KEY", b"RELAY_WEB_PASSWORD"):
    if key + b"=" not in data:
        print(f"ERROR: 备份 .env 缺少 {key.decode()}", file=sys.stderr)
        sys.exit(2)
# 其余 3 键缺失不阻断恢复：BASE_URL 会在恢复后重写，WORKER_URLS 由 relay_config.json 兜底，
# COOKIE_SECURE 默认 false；仅提示人工确认
for key in (b"BASE_URL", b"WORKER_URLS", b"COOKIE_SECURE"):
    if key + b"=" not in data:
        print(f"WARN: 备份 .env 缺少 {key.decode()}（将使用默认值/由脚本补写）")
print(f"  已取回 .env（{len(data)} bytes）")
PY
then
    die "下载 .env 失败：检查 B2 配置或备份 ${BACKUP_ID} 是否完整"
fi
chmod 600 .env
ok ".env 已就绪"

if [ "$ASSUME_YES" = false ]; then
    echo ""
    echo "  即将执行整站冷恢复："
    echo "    备份 ID   : ${BACKUP_ID}"
    echo "    新站点地址: ${BASE_URL}"
    echo "    公网 IP   : ${PUBLIC_IP}"
    echo "    数据库    : 将覆盖本机现有 audiobook 数据库与配置"
    echo ""
    read -r -p "  确认继续？输入 yes: " CONFIRM || CONFIRM=""
    if [ "$CONFIRM" != "yes" ]; then
        echo "  已取消"
        exit 0
    fi
fi

# ─── 5. 启动 PostgreSQL ───
echo ""
echo "[5/8] 启动 PostgreSQL 并等待就绪..."
PG_CONTAINER="$(get_env_kv VPS_CONTAINER "$SB_ENV")"; PG_CONTAINER="${PG_CONTAINER:-audiobook_postgres}"
PG_USER="$(get_env_kv VPS_DB_USER "$SB_ENV")"; PG_USER="${PG_USER:-audiobook_app}"
PG_DB="$(get_env_kv VPS_DB_NAME "$SB_ENV")"; PG_DB="${PG_DB:-audiobook}"
$DC up -d postgres
for i in $(seq 1 60); do
    if docker exec "$PG_CONTAINER" pg_isready -U "$PG_USER" -d "$PG_DB" >/dev/null 2>&1; then
        ok "PostgreSQL 已就绪"
        break
    fi
    if [ "$i" -eq 60 ]; then
        die "PostgreSQL 等待超时（查看: $DC logs postgres）"
    fi
    sleep 2
done

# ─── 6. 全量还原 ───
echo ""
echo "[6/8] 还原数据库 + 配置（含 relay_config.json）..."
info "单事务导入 + 逐表校验，预计 2–5 分钟；失败会自动回滚，不影响当前空库"
if ! "$VENV_DIR/bin/python" supabase_backup/restore.py restore "$BACKUP_ID" --force; then
    die "恢复失败（见上方日志；数据库受单事务保护）。修复后重跑本脚本。"
fi
ok "数据库与配置恢复完成"

# restore 会用备份里的旧 .env 覆盖项目 .env，这里重新写入新站点 BASE_URL
set_env_kv BASE_URL "$BASE_URL" ".env"
# 中继面板「一键写入 Actions Secrets」用的公网地址：docker-compose.yml 里
# RELAY_PUBLIC_HOST/RELAY_PUBLIC_URL 的默认值写死为旧机 202.93.4.34（relay 代码同样兜底该 IP），
# 新机必须显式覆盖，否则会把旧 VPS 的地址写进各 fork 的 POSTGRES_DSN / VPS_RELAY_URL
set_env_kv RELAY_PUBLIC_HOST "$PUBLIC_IP" ".env"
set_env_kv RELAY_PUBLIC_URL "http://${PUBLIC_IP}:38080" ".env"
chmod 600 .env
ok "BASE_URL 已设置为 ${BASE_URL}；中继公网地址 RELAY_PUBLIC_HOST=${PUBLIC_IP} RELAY_PUBLIC_URL=http://${PUBLIC_IP}:38080"

# 备份里的 docker-compose.yml 若与仓库版本不同，恢复为仓库版本，避免后续 git pull 冲突
# （新版 ops.py 已默认保留仓库 compose，不覆盖；此处保留兜底）
if git rev-parse --is-inside-work-tree >/dev/null 2>&1; then
    if ! git diff --quiet -- docker-compose.yml 2>/dev/null; then
        warn "备份中的 docker-compose.yml 与当前仓库版本不同，已切回仓库版本（备份文件保留为 docker-compose.yml.bak_*）"
        git checkout -- docker-compose.yml || true
    fi
fi

# ─── 7. 部署启动 ───
echo ""
if [ "$SKIP_DEPLOY" = true ]; then
    echo "[7/8] 已跳过部署（--skip-deploy）"
    warn "稍后手动部署: bash scripts/deploy/git-server-deploy.sh"
else
    echo "[7/8] 构建镜像并启动全部服务（首次约 5–10 分钟）..."
    if ! bash scripts/deploy/git-server-deploy.sh; then
        die "部署脚本失败，请查看上方日志（数据库已恢复完成，可修复后单独重跑部署脚本）"
    fi
    ok "服务已启动"
fi

# ─── 8. 同步 Web 备份配置 & 验收 ───
echo ""
echo "[8/8] 同步 Web 备份配置并验收..."
esc_sql() { printf '%s' "$1" | sed "s/'/''/g"; }
SQL_UPD="UPDATE public.global_settings SET setting_value='$(esc_sql "$PUBLIC_IP")', updated_at=now() WHERE setting_key='VPS_HOST'; UPDATE public.global_settings SET setting_value='$(esc_sql "$VPS_PASS")', updated_at=now() WHERE setting_key='VPS_PASS';"
if docker exec "$PG_CONTAINER" psql -U "$PG_USER" -d "$PG_DB" -v ON_ERROR_STOP=1 -q -c "$SQL_UPD" >/dev/null 2>&1; then
    ok "已同步 global_settings: VPS_HOST=${PUBLIC_IP}、VPS_PASS=***"
else
    warn "同步 global_settings 的 VPS_HOST/VPS_PASS 失败（可在 Web「数据备份」页手动修改）"
fi

if [ "$SKIP_DEPLOY" = false ]; then
    WEB_CODE="000"
    for i in $(seq 1 30); do
        WEB_CODE="$(curl -s -o /dev/null -w '%{http_code}' --max-time 5 http://127.0.0.1:59386/api/system/health || true)"
        [ "$WEB_CODE" = "200" ] && break
        sleep 2
    done
    if [ "$WEB_CODE" = "200" ]; then
        ok "Web 健康检查 200"
    else
        warn "Web 健康检查未通过（HTTP ${WEB_CODE}），查看 docker logs audiobook_web"
    fi

    RELAY_KEY="$(awk -F= '/^RELAY_API_KEY=/{print substr($0, index($0,"=")+1); exit}' .env | tr -d '\r')"
    RELAY_CODE="000"
    if [ -n "$RELAY_KEY" ]; then
        RELAY_CODE="$(curl -s -o /dev/null -w '%{http_code}' --max-time 10 \
            -H "X-Relay-Key: ${RELAY_KEY}" http://127.0.0.1:38080/api/status || true)"
    fi
    if [ "$RELAY_CODE" = "200" ]; then
        ok "中继健康检查 200（带 X-Relay-Key）"
    else
        warn "中继健康检查未通过（HTTP ${RELAY_CODE}），查看 docker logs hf-vps-relay"
    fi

    RELAY_CONTAINER="$(get_env_kv VPS_RELAY_CONTAINER "$SB_ENV")"; RELAY_CONTAINER="${RELAY_CONTAINER:-hf-vps-relay}"
    if docker exec "$RELAY_CONTAINER" sh -c 'test -f /data/relay_config.json' >/dev/null 2>&1; then
        ok "relay_config.json 已在中继容器中加载"
    else
        warn "中继容器内未找到 /data/relay_config.json；可执行:"
        warn "  .venv/bin/python supabase_backup/restore.py restore ${BACKUP_ID} --config-only --force && docker restart ${RELAY_CONTAINER}"
    fi

    # 中继面板「一键写入 Actions Secrets」用的公网地址必须是本机，否则会写旧 VPS 地址进 fork
    RELAY_PUBLIC_ENV="$(docker exec "$RELAY_CONTAINER" printenv RELAY_PUBLIC_HOST 2>/dev/null | tr -d '\r' || true)"
    if [ "$RELAY_PUBLIC_ENV" = "$PUBLIC_IP" ]; then
        ok "中继 Actions Secrets 公网地址 RELAY_PUBLIC_HOST=${RELAY_PUBLIC_ENV}"
    else
        warn "中继 RELAY_PUBLIC_HOST=${RELAY_PUBLIC_ENV:-<未设置>} 与当前公网 IP ${PUBLIC_IP} 不一致；面板「一键写入 Secrets」会把这个地址写进 fork，请修正 .env 的 RELAY_PUBLIC_HOST/RELAY_PUBLIC_URL 后执行: docker compose up -d --no-deps vps-relay"
    fi

    if [ -f backups/b2_schedule.json ]; then
        ok "定时备份配置已恢复（backups/b2_schedule.json）"
    else
        warn "备份中无 b2_schedule.json（旧备份不含此项），定时备份默认关闭，请在 Web「数据备份」页重新开启"
    fi

    PENDING_RESUME="$(docker exec "$PG_CONTAINER" psql -U "$PG_USER" -d "$PG_DB" -tAc \
        "SELECT count(*) FROM public.book_processing_states WHERE pending_resume = true;" \
        2>/dev/null | tr -d '[:space:]' || true)"
    if [ -n "$PENDING_RESUME" ] && [ "$PENDING_RESUME" -gt 0 ] 2>/dev/null; then
        warn "检测到 ${PENDING_RESUME} 个 pending_resume 续跑状态；output_data 卷未备份，中间产物不存在，请到 Web 检查后再续跑"
    fi

    # 备份早于 migration 007 时，youtube_channel_id 列由迁移补出但历史数据不会自动回填
    YT_EMPTY="$(docker exec "$PG_CONTAINER" psql -U "$PG_USER" -d "$PG_DB" -tAc \
        "SELECT count(*) FROM public.channels WHERE youtube_channel_id IS NULL OR youtube_channel_id = '';" \
        2>/dev/null | tr -d '[:space:]' || true)"
    if [ -n "$YT_EMPTY" ] && [ "$YT_EMPTY" -gt 0 ] 2>/dev/null; then
        warn "检测到 ${YT_EMPTY} 个频道未回填 youtube_channel_id（备份早于 2026-12-30 时会出现），按 YouTube 账号精确查重暂不可用；请重跑回填脚本："
        warn "  docker cp scripts/backfill_youtube_channel_ids.py audiobook_web:/tmp/ && docker exec -w /app -e PYTHONPATH=/app audiobook_web python /tmp/backfill_youtube_channel_ids.py"
    fi

    COUNTS="$(docker exec "$PG_CONTAINER" psql -U "$PG_USER" -d "$PG_DB" -tAc \
        "SELECT 'books='||(SELECT count(*) FROM books)||' chapters='||(SELECT count(*) FROM audiobook_chapters)||' settings='||(SELECT count(*) FROM global_settings);" \
        2>/dev/null | tr -d '[:space:]' || true)"
    if [ -n "$COUNTS" ]; then
        info "数据行数: ${COUNTS}"
    fi
fi

echo ""
echo "═══════════════════════════════════════════════════"
echo "  整站冷恢复完成"
echo "═══════════════════════════════════════════════════"
echo ""
echo "  Web 管理系统:  http://${PUBLIC_IP}:59386"
echo "  HF 中继面板:   http://${PUBLIC_IP}:38080"
echo ""
echo "  仍需手动确认："
echo "  1. Google Cloud Console → OAuth 客户端添加授权重定向 URI："
echo "     ${BASE_URL}/api/oauth/callback"
echo "  2. 浏览器登录 Web（密码为 .env 中 APP_PASSWORD）与中继面板（.env 中 RELAY_WEB_PASSWORD）"
echo "  3. 到 Web「数据备份」页手动备份一次，确认新链路可用"
echo "  4. 确认三个 HF Worker 在线（HF Space 的 RELAY_API_KEY 与 .env 一致）"
echo "  5. 若启用了 GitHub Actions 溢出扩容：各 fork 仓库的 Actions Secrets（POSTGRES_DSN/VPS_RELAY_URL/RELAY_API_KEY）"
echo "     存在 GitHub 侧、不在 B2 备份内，请到中继面板对每个账号点一次「配置Secrets」重新写入（会使用本机地址 ${PUBLIC_IP}）"
echo ""
