"""中继面板脚本语法守卫：渲染后的 <script> 必须能通过 node --check。

背景：_PANEL_HTML 是普通三引号字符串，JS 里的换行必须写成双反斜杠 \\n，
否则会被 Python 提前转义成真实换行，导致整段脚本语法错误、面板白屏/按钮失效。
"""

import importlib.util
import os
import pathlib
import re
import shutil
import subprocess
import tempfile

RELAY_APP = pathlib.Path(__file__).resolve().parents[1] / "hf_workers" / "vps_relay" / "app.py"


def _render_panel():
    saved = {k: os.environ.get(k) for k in ("RELAY_CONFIG_FILE", "RELAY_API_KEY")}
    os.environ["RELAY_CONFIG_FILE"] = str(pathlib.Path(tempfile.mkdtemp()) / "relay_cfg.json")
    os.environ["RELAY_API_KEY"] = "k" * 64
    try:
        spec = importlib.util.spec_from_file_location("vps_relay_panel_js_test", RELAY_APP)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        return mod._PANEL_HTML
    finally:
        for k, v in saved.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v


def test_panel_script_syntax_valid():
    html = _render_panel()
    scripts = re.findall(r"<script[^>]*>(.*?)</script>", html, re.S)
    assert scripts, "面板缺少 <script>"
    node = shutil.which("node")
    if not node:
        return  # 无 node 环境跳过语法校验
    tmp = pathlib.Path(tempfile.mkdtemp())
    for i, sc in enumerate(scripts):
        f = tmp / f"panel_{i}.js"
        f.write_text(sc, encoding="utf-8")
        r = subprocess.run([node, "--check", str(f)], capture_output=True, text=True)
        assert r.returncode == 0, f"面板脚本语法错误: {r.stderr[:500]}"


def test_panel_has_expected_controls():
    html = _render_panel()
    for needle in ("gh-f-enabled", "配置Secrets", "测试代理", "ghSetupSecrets", "ghTestProxy"):
        assert needle in html, f"面板缺少 {needle}"
