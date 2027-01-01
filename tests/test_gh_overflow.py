"""GitHub Actions 混合模式扩容逻辑单测（账号校验/脱敏与溢出派发预算）。"""

import importlib.util
import pathlib
import tempfile

import pytest

RELAY_APP = pathlib.Path(__file__).resolve().parents[1] / "hf_workers" / "vps_relay" / "app.py"


@pytest.fixture(scope="module")
def relay():
    import os

    saved = {k: os.environ.get(k) for k in ("RELAY_CONFIG_FILE", "RELAY_API_KEY")}
    os.environ["RELAY_CONFIG_FILE"] = str(pathlib.Path(tempfile.mkdtemp()) / "relay_cfg.json")
    os.environ["RELAY_API_KEY"] = "k" * 64
    try:
        spec = importlib.util.spec_from_file_location("vps_relay_gh_overflow_test", RELAY_APP)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
    finally:
        for k, v in saved.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v
    yield mod


def _acc(mod, **kw):
    base = {
        "id": "a" * 8,
        "name": "acc1",
        "owner": "altuser1",
        "repo": "yt_aduio_book_one_to_all_v2",
        "workflow": "gh-worker.yml",
        "ref": "main",
        "token": "ghp_1234567890abcdef",
        "proxy": "socks5h://user:pass@1.2.3.4:1080",
        "max_concurrent": 1,
        "enabled": True,
        "note": "",
        "secrets_ready": True,
    }
    base.update(kw)
    return base


def test_account_validation_and_masking(relay):
    acc, err = relay._gh_build_account(
        {"name": "acc1", "owner": "altuser1", "repo": "yt_aduio_book_one_to_all_v2",
         "token": "ghp_1234567890abcdef", "proxy": "socks5h://user:pass@1.2.3.4:1080"},
        None, is_create=True,
    )
    assert err == "" and acc
    assert acc["workflow"] == "gh-worker.yml" and acc["ref"] == "main" and acc["enabled"] is False
    pub = relay._gh_account_public(acc)
    assert pub["token"] == "" and pub["proxy"] == ""
    assert "***" in pub["proxy_masked"] and "pass" not in pub["proxy_masked"]
    assert pub["has_token"] is True and pub["token_masked"].startswith("ghp_")

    # 缺少 token / 非法用户名 / 非法代理协议
    _, e1 = relay._gh_build_account({"owner": "u1", "repo": "r"}, None, is_create=True)
    _, e2 = relay._gh_build_account({"owner": "bad user!", "repo": "r", "token": "t" * 20}, None, is_create=True)
    _, e3 = relay._gh_build_account({"owner": "u1", "repo": "r", "token": "t" * 20, "proxy": "ftp://x"}, None, is_create=True)
    assert e1 and e2 and e3


def test_partial_update_keeps_token_and_masked_proxy(relay):
    acc = _acc(relay)
    upd, err = relay._gh_build_account({"enabled": False}, acc, is_create=False)
    assert err == "" and upd["enabled"] is False
    assert upd["token"] == acc["token"] and upd["proxy"] == acc["proxy"]
    # 提交脱敏代理（含 ***）不覆盖原代理；显式新代理才替换
    upd2, _ = relay._gh_build_account({"proxy": "socks5h://***@1.2.3.4:1080"}, acc, is_create=False)
    assert upd2["proxy"] == acc["proxy"]
    upd3, _ = relay._gh_build_account({"proxy": ""}, acc, is_create=False)
    assert upd3["proxy"] == ""
    upd4, _ = relay._gh_build_account({"proxy": "http://10.0.0.1:8080"}, acc, is_create=False)
    assert upd4["proxy"] == "http://10.0.0.1:8080"


def test_overflow_dispatch_budget_and_accounts(relay):
    calls = []

    def fake_http(account, method, path, body=None, timeout=12):
        calls.append((account.get("name"), method, path, body))
        if method == "GET" and "/runs" in path:
            return 200, {"workflow_runs": []}, ""
        if method == "POST" and "/dispatches" in path:
            return 204, None, ""
        return 404, {"message": "nf"}, "not found"

    relay._gh_http = fake_http
    relay._gh_state["accounts"].clear()
    relay._set_cfg("gh_enabled", True)
    relay._set_cfg("gh_backlog_threshold", 6)
    relay._set_cfg("gh_max_concurrent", 4)
    relay._set_cfg("gh_accounts", [
        _acc(relay, id="aaa1", name="acc1", owner="u1", max_concurrent=2),
        _acc(relay, id="bbb2", name="acc2", owner="u2", max_concurrent=2, proxy=""),
    ])

    # 未超过阈值时不派发
    assert relay._gh_dispatch_for_backlog(6) == 0
    assert not calls

    # 超过阈值：budget = min(4, 10-6) = 4，按账号并发上限分配
    n = relay._gh_dispatch_for_backlog(10)
    posts = [c for c in calls if c[1] == "POST"]
    assert n == 4 and len(posts) == 4
    assert sorted(c[0] for c in posts) == ["acc1", "acc1", "acc2", "acc2"]
    body = posts[0][3]
    assert body["inputs"]["job_type"] == "tg_cache_pipeline"
    assert body["inputs"]["job_id"] == "0" and body["inputs"]["dry_run"] == "false"

    # 去重窗口内再次调用不会重复派发
    assert relay._gh_dispatch_for_backlog(10) == 0

    # 关闭扩容开关或所有账号停用时不派发
    calls.clear()
    relay._set_cfg("gh_enabled", False)
    assert relay._gh_dispatch_for_backlog(20) == 0
    relay._set_cfg("gh_enabled", True)
    relay._set_cfg("gh_accounts", [dict(relay._gh_accounts_raw()[0], enabled=False)])
    assert relay._gh_dispatch_for_backlog(20) == 0


def test_dispatch_failure_marks_backoff(relay):
    def fake_http(account, method, path, body=None, timeout=12):
        if method == "GET":
            return 200, {"workflow_runs": []}, ""
        return 422, {"message": "Workflow does not have 'workflow_dispatch' trigger"}, "Workflow does not have 'workflow_dispatch' trigger"

    relay._gh_http = fake_http
    relay._gh_state["accounts"].clear()
    relay._set_cfg("gh_enabled", True)
    relay._set_cfg("gh_backlog_threshold", 1)
    relay._set_cfg("gh_max_concurrent", 2)
    relay._set_cfg("gh_accounts", [_acc(relay, id="ccc3", name="acc3")])
    assert relay._gh_dispatch_for_backlog(5) == 0
    st = relay._gh_state["accounts"]["ccc3"]
    assert "422" in st["last_error"] and "dispatch" in st["last_error"].lower() or "422" in st["last_error"]
    assert relay._gh_account_backoff_remaining("ccc3") > 0


def test_secret_values_and_dsn_masking(relay):
    relay.POSTGRES_DSN = "postgresql://audiobook_app:pw123@postgres:5432/audiobook"
    vals = relay._gh_secret_values()
    assert vals["POSTGRES_DSN"] == "postgresql://audiobook_app:pw123@202.93.4.34:5432/audiobook"
    assert vals["VPS_RELAY_URL"] == "http://202.93.4.34:38080"
    assert vals["RELAY_API_KEY"] == "k" * 64
    masked = relay._gh_mask_dsn(vals["POSTGRES_DSN"])
    assert "pw123" not in masked and "202.93.4.34:5432" in masked


def test_setup_secrets_endpoint_encrypts_and_verifies(relay):
    from nacl import public as nacl_public
    import base64 as b64

    priv = nacl_public.PrivateKey.generate()
    pub_b64 = b64.b64encode(bytes(priv.public_key)).decode()
    calls = []
    decrypted = {}

    def fake_http(account, method, path, body=None, timeout=12):
        calls.append((method, path))
        if method == "GET" and path.endswith("/secrets/public-key"):
            return 200, {"key": pub_b64, "key_id": "42"}, ""
        if method == "PUT" and "/actions/secrets/" in path:
            name = path.rsplit("/", 1)[1]
            enc = b64.b64decode(body["encrypted_value"])
            decrypted[name] = nacl_public.SealedBox(priv).decrypt(enc).decode()
            return 201, None, ""
        if method == "GET" and path.endswith("/secrets?per_page=100"):
            return 200, {"secrets": [{"name": n} for n in ("POSTGRES_DSN", "VPS_RELAY_URL", "RELAY_API_KEY")]}, ""
        return 404, None, "not found"

    saved_http = relay._gh_http
    saved_accs = relay._gh_accounts_raw()
    relay._gh_http = fake_http
    relay._set_cfg("gh_accounts", [_acc(relay, id="sec1")])
    try:
        client = relay.app.test_client()
        resp = client.post("/api/gh-accounts/sec1/setup-secrets", headers={"X-Relay-Key": "k" * 64}, json={})
        data = resp.get_json()
    finally:
        relay._gh_http = saved_http
        relay._set_cfg("gh_accounts", saved_accs)

    assert resp.status_code == 200
    assert data["ok"] is True
    assert sorted(decrypted) == ["POSTGRES_DSN", "RELAY_API_KEY", "VPS_RELAY_URL"]
    assert decrypted["RELAY_API_KEY"] == "k" * 64
    assert data["values"]["RELAY_API_KEY"] != "k" * 64  # 返回值已脱敏
    assert "pw123" not in data["values"]["POSTGRES_DSN"]


def test_proxy_check_success_and_failure(relay, monkeypatch):
    class _Resp:
        def __init__(self, code, payload):
            self.status_code = code
            self._payload = payload
            self.text = str(payload)

        def json(self):
            return self._payload

    def fake_get(url, **kw):
        if "ipify" in url:
            return _Resp(200, {"ip": "203.0.113.9"})
        return _Resp(200, {"login": "altuser1"})

    monkeypatch.setattr(relay.requests, "get", fake_get)
    out = relay._gh_check_proxy("socks5h://u:p@1.2.3.4:1080", "ghp_x")
    assert out["ok"] is True
    assert out["mode"] == "proxy"
    assert out["egress_ip"] == "203.0.113.9"
    assert "p@1.2.3.4" not in out["proxy_masked"] and "1.2.3.4:1080" in out["proxy_masked"]
    assert out["github_login"] == "altuser1"
    assert out["latency_ms"] is not None

    def boom(url, **kw):
        raise RuntimeError("proxy refused")

    monkeypatch.setattr(relay.requests, "get", boom)
    bad = relay._gh_check_proxy("socks5h://u:p@1.2.3.4:1080", "")
    assert bad["ok"] is False and bad["errors"] and "proxy refused" in bad["errors"][0]

    direct = relay._gh_check_proxy("", "")
    assert direct["ok"] is False and direct["mode"] == "direct"


def test_proxy_check_routes(relay, monkeypatch):
    monkeypatch.setattr(relay, "_gh_check_proxy", lambda proxy, token="", timeout=10: {
        "ok": True, "mode": "proxy" if proxy else "direct", "proxy_masked": relay._mask_proxy(proxy),
        "egress_ip": "203.0.113.9", "latency_ms": 12, "github_code": 200, "github_login": "", "errors": [],
    })
    client = relay.app.test_client()
    H = {"X-Relay-Key": "k" * 64}
    r = client.post("/api/gh-proxy-check", headers=H, json={"proxy": "socks5h://u:p@1.2.3.4:1080"})
    assert r.status_code == 200 and r.get_json()["ok"] is True
    r = client.post("/api/gh-proxy-check", headers=H, json={"proxy": "socks5h://***@1.2.3.4:1080"})
    assert r.get_json()["ok"] is False and "掩码" in r.get_json()["error"]
    r = client.post("/api/gh-proxy-check", headers=H, json={"proxy": "ftp://1.2.3.4"})
    assert r.get_json()["ok"] is False

    saved = relay._gh_accounts_raw()
    relay._set_cfg("gh_accounts", [_acc(relay, id="px1")])
    try:
        r = client.post("/api/gh-accounts/px1/test-proxy", headers=H, json={})
        d = r.get_json()
        assert d["ok"] is True and d["account"] == "acc1"
    finally:
        relay._set_cfg("gh_accounts", saved)


def test_new_account_default_disabled_and_auto_secrets_on_save(relay, monkeypatch):
    from unittest.mock import patch

    client = relay.app.test_client()
    H = {"X-Relay-Key": "k" * 64}
    saved_accounts = relay._gh_accounts_raw()

    # 1) 创建：默认停用；保存时自动写 Secrets（成功 → secrets_ready=True，保住 enabled 请求）
    ok_payload = {"ok": True, "results": [], "present": list(relay._GH_SECRET_NAMES), "missing": [], "values": {}}
    with patch.object(relay, "_gh_setup_secrets_for", return_value=ok_payload) as m:
        r = client.post("/api/gh-accounts", headers=H, json={
            "name": "n1", "owner": "altuser2", "repo": "yt_aduio_book_one_to_all_v2", "token": "github_pat_abcdefgh12345678",
        })
        d = r.get_json()
        assert d["ok"] and d["account"]["enabled"] is False
        assert d["account"]["secrets_ready"] is True
        assert d["secrets"]["ok"] is True and m.call_count == 1

    # 2) 创建并显式启用，但 Secrets 写入失败 → 强制停用并标记 forced_disabled
    bad_payload = {"ok": False, "error": "获取仓库公钥失败（Token 需具备 Secrets: Read and write）: not found"}
    with patch.object(relay, "_gh_setup_secrets_for", return_value=bad_payload):
        r = client.post("/api/gh-accounts", headers=H, json={
            "name": "n2", "owner": "altuser3", "repo": "yt_aduio_book_one_to_all_v2", "token": "github_pat_abcdefgh12345678",
            "enabled": True,
        })
        d = r.get_json()
        assert d["ok"] is True
        assert d["account"]["enabled"] is False
        assert d["account"]["secrets_ready"] is False
        assert d["secrets"].get("forced_disabled") is True

    # 恢复，避免影响其它测试
    relay._set_cfg("gh_accounts", saved_accounts)


def test_dispatch_skips_accounts_without_secrets(relay, monkeypatch):
    calls = []

    def fake_http(account, method, path, body=None, timeout=12):
        calls.append((account.get("name"), method, path))
        if "secrets" in path:
            return 200, {"secrets": [{"name": n} for n in ("POSTGRES_DSN",)]}, ""  # 缺另外两个
        if method == "GET" and "/runs" in path:
            return 200, {"workflow_runs": []}, ""
        if method == "POST" and "/dispatches" in path:
            return 204, None, ""
        return 404, None, "nf"

    monkeypatch.setattr(relay, "_gh_http", fake_http)
    relay._gh_state["accounts"].clear()
    relay._set_cfg("gh_enabled", True)
    relay._set_cfg("gh_backlog_threshold", 1)
    relay._set_cfg("gh_max_concurrent", 2)
    saved = relay._gh_accounts_raw()

    # secrets_ready=False 直接跳过
    relay._set_cfg("gh_accounts", [_acc(relay, id="s1", name="acc_s1", secrets_ready=False)])
    assert relay._gh_dispatch_for_backlog(10) == 0
    assert not [c for c in calls if c[1] == "POST"]

    # secrets_ready=None 且只读探测发现缺 Secrets → 跳过并回写 False
    calls.clear()
    relay._gh_state["accounts"].clear()
    relay._set_cfg("gh_accounts", [_acc(relay, id="s2", name="acc_s2", secrets_ready=None)])
    assert relay._gh_dispatch_for_backlog(10) == 0
    assert not [c for c in calls if c[1] == "POST"]
    acc_after = next(a for a in relay._gh_accounts_raw() if a["id"] == "s2")
    assert acc_after["secrets_ready"] is False

    relay._set_cfg("gh_accounts", saved)


def test_relay_callback_ignores_non_terminal_status(relay):
    """Worker 把任务回队（requeued）后回调中继：中继不得把非终态写成 hf_jobs.status。"""
    H = {"X-Relay-Key": "k" * 64}
    r = relay.app.test_client().post("/api/callback", headers=H, json={"job_id": 1, "status": "requeued", "worker_id": "w1"})
    assert r.status_code == 200 and r.get_json().get("ignored") is True
