"""上传体积优化配置测试：音频码率与 x264 编码参数。

背景：代理按双向计费，上传体积 = 2×视频文件。历史实现把音频硬编码为 192kbps
（源音频仅约 124kbps），视频用 ultrafast 默认 crf 且无长关键帧间隔，导致 85% 以上
流量浪费在可压缩的音频上。本测试保证：
  1) AUDIO_BITRATE_KBPS / VIDEO_X264_* 配置可被正确读取并做范围夹取；
  2) generate_video 的 ffmpeg 命令行实际使用配置值；
  3) 关键模块中不再残留硬编码的 192k。
"""
from pathlib import Path

from PIL import Image

from pipeline import config as cfg
from pipeline import youtube as yt


ROOT = Path(__file__).resolve().parent.parent


def _reset_cfg():
    cfg.apply_runtime_config({})


def test_audio_bitrate_default_and_clamp():
    _reset_cfg()
    assert cfg.audio_bitrate_kbps() == 96

    cfg.apply_runtime_config({"AUDIO_BITRATE_KBPS": "64"})
    assert cfg.audio_bitrate_kbps() == 64

    cfg.apply_runtime_config({"AUDIO_BITRATE_KBPS": "999"})
    assert cfg.audio_bitrate_kbps() == 320

    cfg.apply_runtime_config({"AUDIO_BITRATE_KBPS": "1"})
    assert cfg.audio_bitrate_kbps() == 32

    cfg.apply_runtime_config({"AUDIO_BITRATE_KBPS": "not-a-number"})
    assert cfg.audio_bitrate_kbps() == 96
    _reset_cfg()


def test_video_encode_options_default_and_fallback():
    _reset_cfg()
    assert cfg.video_encode_options() == {"preset": "veryfast", "crf": 26, "keyint": 600}

    cfg.apply_runtime_config({
        "VIDEO_X264_PRESET": "fast",
        "VIDEO_X264_CRF": "26",
        "VIDEO_KEYFRAME_INTERVAL": "300",
    })
    assert cfg.video_encode_options() == {"preset": "fast", "crf": 26, "keyint": 300}

    # 非法预设回退 veryfast；crf / keyint 夹到合法区间（crf 上限 51）
    cfg.apply_runtime_config({
        "VIDEO_X264_PRESET": "bogus",
        "VIDEO_X264_CRF": "99",
        "VIDEO_KEYFRAME_INTERVAL": "0",
    })
    assert cfg.video_encode_options() == {"preset": "veryfast", "crf": 51, "keyint": 1}
    _reset_cfg()


def test_generate_video_uses_configured_encode_options(tmp_path, monkeypatch):
    image_path = tmp_path / "cover.jpg"
    Image.new("RGB", (1920, 1080), (30, 60, 90)).save(image_path, format="JPEG")
    audio_path = tmp_path / "audio.mp3"
    audio_path.write_bytes(b"fake-mp3")
    output_path = tmp_path / "out.mp4"

    captured = {}

    def fake_run(cmd, **kwargs):
        captured["cmd"] = cmd

        class Result:
            returncode = 0
            stdout = ""
            stderr = ""

        Path(cmd[-1]).write_bytes(b"fake-mp4")
        return Result()

    monkeypatch.setattr(yt.subprocess, "run", fake_run)
    cfg.apply_runtime_config({
        "AUDIO_BITRATE_KBPS": "64",
        "VIDEO_X264_PRESET": "faster",
        "VIDEO_X264_CRF": "25",
        "VIDEO_KEYFRAME_INTERVAL": "480",
    })
    try:
        assert yt.generate_video(str(audio_path), str(image_path), str(output_path), "1080p") is True
    finally:
        _reset_cfg()

    cmd = captured["cmd"]
    assert cmd[cmd.index("-preset") + 1] == "faster"
    assert cmd[cmd.index("-crf") + 1] == "25"
    assert cmd[cmd.index("-g") + 1] == "480"
    assert "-tune" in cmd and cmd[cmd.index("-tune") + 1] == "stillimage"
    # 音频正常走 copy；封装失败回退 AAC 时才使用配置的码率
    assert "-c:a" in cmd and cmd[cmd.index("-c:a") + 1] == "copy"


def test_generate_video_aac_fallback_uses_configured_bitrate(tmp_path, monkeypatch):
    image_path = tmp_path / "cover.jpg"
    Image.new("RGB", (1920, 1080), (30, 60, 90)).save(image_path, format="JPEG")
    audio_path = tmp_path / "audio.mp3"
    audio_path.write_bytes(b"fake-mp3")
    output_path = tmp_path / "out.mp4"

    calls = []

    def fake_run(cmd, **kwargs):
        calls.append(cmd)

        class Result:
            returncode = 1 if len(calls) == 1 else 0
            stdout = ""
            stderr = "copy failed"

        if len(calls) == 2:
            Path(cmd[-1]).write_bytes(b"fake-mp4")
        return Result()

    monkeypatch.setattr(yt.subprocess, "run", fake_run)
    cfg.apply_runtime_config({"AUDIO_BITRATE_KBPS": "64"})
    try:
        assert yt.generate_video(str(audio_path), str(image_path), str(output_path), "1080p") is True
    finally:
        _reset_cfg()

    assert len(calls) == 2
    fallback_cmd = calls[1]
    assert fallback_cmd[fallback_cmd.index("-c:a") + 1] == "aac"
    assert fallback_cmd[fallback_cmd.index("-b:a") + 1] == "64k"


def test_no_hardcoded_audio_bitrate_left():
    for rel in ("pipeline/bgm.py", "pipeline/deepfilter.py", "pipeline/youtube.py"):
        text = (ROOT / rel).read_text(encoding="utf-8")
        assert '"192k"' not in text and "'192k'" not in text, f"{rel} 仍存在硬编码 192k"
