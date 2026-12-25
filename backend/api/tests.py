"""Test API router aggregator.

Original tests.py (1137 lines) split into:
- tests_ai.py          - AI generation tests
- tests_upload.py      - YouTube upload credential tests
- tests_tg_download.py - TG audio download tests
- tests_hf_audio.py    - HF 数据集音频缓存测试
- tests_bgm.py         - BGM mix tests

Shared helpers in _test_shared.py.

注意：各子模块都把路由挂到 _test_shared.router 这同一个 APIRouter 上，
因此必须在这里全部导入，路由才会注册到 /api/tests/*。
"""

from .tests_ai import router  # noqa: F401
from . import tests_upload  # noqa: F401  - /api/tests/upload
from . import tests_tg_download  # noqa: F401  - /api/tests/tg-download
from . import tests_hf_audio  # noqa: F401  - /api/tests/hf-audio
from . import tests_bgm  # noqa: F401  - /api/tests/bgm/*
