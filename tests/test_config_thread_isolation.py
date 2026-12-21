"""pipeline.config 线程级运行配置隔离测试。

背景：unified_worker 会在同一进程内用多线程并发处理多个频道任务；
若运行配置仍是进程级全局，A 频道任务的 PROJECT_FLAG / YOUTUBE_CHANNEL_NAME
会被 B 频道任务覆盖，导致上传、状态落库、播放列表同步串台。
"""
import threading
import time

from pipeline import config as cfg


def test_concurrent_jobs_are_isolated():
    errors = []
    barrier = threading.Barrier(2, timeout=10)

    def worker(flag, channel):
        try:
            cfg.apply_runtime_config({
                "PROJECT_FLAG": flag,
                "YOUTUBE_CHANNEL_NAME": channel,
                "YOUTUBE_DAILY_PUBLISH_LIMIT": 3,
            })
            barrier.wait()
            for _ in range(100):
                assert cfg.PROJECT_FLAG == flag
                assert cfg.YOUTUBE_CHANNEL_NAME == channel
                assert cfg.get_config("PROJECT_FLAG") == flag
                time.sleep(0.001)
        except Exception as exc:  # noqa: BLE001
            errors.append(exc)

    t1 = threading.Thread(target=worker, args=("琥珀书厅", "琥珀书厅"))
    t2 = threading.Thread(target=worker, args=("灯塔书港", "灯塔书港"))
    t1.start()
    t2.start()
    t1.join(timeout=15)
    t2.join(timeout=15)
    assert not errors, errors


def test_set_config_only_affects_current_thread():
    cfg.apply_runtime_config({"PROJECT_FLAG": "主频道"})
    seen = {}

    def worker():
        cfg.apply_runtime_config({"PROJECT_FLAG": "子频道"})
        cfg.set_config("PROJECT_FLAG", "子频道-改")
        seen["child"] = cfg.PROJECT_FLAG

    t = threading.Thread(target=worker)
    t.start()
    t.join(timeout=10)
    assert seen["child"] == "子频道-改"
    assert cfg.PROJECT_FLAG == "主频道"
    assert cfg.get_config("PROJECT_FLAG") == "主频道"


def test_untouched_thread_falls_back_to_module_defaults():
    cfg.apply_runtime_config({"PROJECT_FLAG": "某频道", "YOUTUBE_CHANNEL_NAME": "某频道"})
    seen = {}

    def worker():
        # 未调用 apply_runtime_config 的辅助线程（如下载线程池）：回落到默认值
        seen["flag"] = cfg.ENABLE_YOUTUBE_UPLOAD
        seen["max_retries"] = cfg.MAX_RETRIES

    t = threading.Thread(target=worker)
    t.start()
    t.join(timeout=10)
    assert seen["flag"] == cfg.DEFAULT_RUNTIME_CONFIG["ENABLE_YOUTUBE_UPLOAD"]
    assert seen["max_retries"] == cfg.DEFAULT_RUNTIME_CONFIG["MAX_RETRIES"]


def test_child_thread_inherits_parent_snapshot():
    """任务线程内部线程池（音频下载/降噪）的子线程需继承父线程配置快照。"""
    seen = {}

    def parent(flag):
        cfg.apply_runtime_config({"PROJECT_FLAG": flag, "YOUTUBE_CHANNEL_NAME": flag})
        snapshot = cfg.current_thread_snapshot()
        child_done = threading.Event()

        def child():
            # 模拟线程池子线程：未调用 apply_runtime_config，显式继承父线程快照
            cfg.adopt_thread_snapshot(snapshot)
            seen[flag] = (cfg.PROJECT_FLAG, cfg.YOUTUBE_CHANNEL_NAME, cfg.get_config("PROJECT_FLAG"))
            child_done.set()

        t = threading.Thread(target=child)
        t.start()
        t.join(timeout=10)
        assert child_done.is_set()

    t1 = threading.Thread(target=parent, args=("琥珀书厅",))
    t2 = threading.Thread(target=parent, args=("灯塔书港",))
    t1.start()
    t2.start()
    t1.join(timeout=15)
    t2.join(timeout=15)
    assert seen["琥珀书厅"] == ("琥珀书厅", "琥珀书厅", "琥珀书厅")
    assert seen["灯塔书港"] == ("灯塔书港", "灯塔书港", "灯塔书港")

