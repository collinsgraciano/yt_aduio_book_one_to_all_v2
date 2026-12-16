"""任务停止信号 — 用明确的异常类型替代中文文案判断。"""

from __future__ import annotations

STOP_MESSAGE = "用户手动停止"


class StopRequested(RuntimeError):
    """用户请求停止任务。继承 RuntimeError 以兼容既有 except RuntimeError 捕获。"""

    def __init__(self, message: str = STOP_MESSAGE):
        super().__init__(message or STOP_MESSAGE)


def is_stop_signal(value) -> bool:
    """判断异常或 stop_reason 文案是否表示「用户手动停止」。

    新代码抛出 StopRequested；同时兼容历史结果/旧模块返回的中文文案。
    """
    if isinstance(value, StopRequested):
        return True
    if value is None:
        return False
    return "用户手动停止" in str(value)
