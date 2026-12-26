"""配置参数 Schema 定义 — 95+ 参数的元数据。

每个参数的 schema 包含：
  - type: str / int / float / bool / enum
  - category: 分组名称
  - label: 界面显示名
  - default: 默认值
  - description: 说明
  - min / max: 范围限制（int/float）
  - options: 枚举选项（enum）
  - secret: 是否敏感信息（界面脱敏）
  - global: 是否全局共享（存 global_settings 表）
  - readonly: 是否只读
  - ui_hidden: 是否在全局设置页隐藏（仅后台/兼容保留，不在界面展示）
  - advanced: 是否归入该分类的「高级参数」折叠区
  - subsection: 分类内的小节标题（相邻同值项归到同一小节）
"""

from __future__ import annotations


CONFIG_SCHEMA: dict[str, dict] = {
    # ═══ 🔑 密钥与认证 ═══
    "POSTGRES_DSN": {
        "type": "str", "category": "🔑 密钥与认证", "label": "PostgreSQL 连接串",
        "default": "", "description": "PostgreSQL 数据库连接串（运行时由 DATABASE_URL 环境变量注入，此处值不生效）",
        "secret": True, "global": True, "ui_hidden": True,
    },
    "AI_API_BASE_URL": {
        "type": "str", "category": "🔑 密钥与认证", "label": "统一 AI 服务地址",
        "default": "http://45.13.214.22:3000/v1",
        "description": "旧版单通道字段：仅当 AI_TEXT_CHAIN / AI_IMAGE_CHAIN 均为空时回落使用",
        "global": True, "ui_hidden": True,
    },
    "AI_API_KEY": {
        "type": "str", "category": "🔑 密钥与认证", "label": "统一 AI 服务密钥",
        "default": "",
        "description": "旧版单通道字段：仅当 AI 调用链为空时回落使用（仅存 global_settings，不写入仓库）",
        "secret": True, "global": True, "ui_hidden": True,
    },

    # ═══ 🗄️ 数据库与表 ═══
    "BOOK_STATE_TABLE": {
        "type": "str", "category": "🗄️ 数据库与表", "label": "状态表名",
        "default": "book_processing_states", "readonly": True, "ui_hidden": True,
    },
    "CLOUD_RUNTIME_SETTINGS_TABLE": {
        "type": "str", "category": "🗄️ 数据库与表", "label": "云端设置表",
        "default": "channel_runtime_settings", "readonly": True, "ui_hidden": True,
    },
    "YOUTUBE_PODCAST_SHOW_PLAYLIST_SETTING_KEY": {
        "type": "str", "category": "🗄️ 数据库与表", "label": "Show Playlist键名",
        "default": "podcast_longform_show_playlist_id", "readonly": True, "ui_hidden": True,
    },
    "REMOTE_DATABASE_URL": {
        "type": "str", "category": "🗄️ 数据库与表", "label": "远程数据库DSN",
        "default": "",
        "description": "audiobook_pipeline 远程数据库连接串，用于同步章节状态到远程库",
        "secret": True, "global": True,
    },

    # ═══ 📁 存储路径 ═══
    "OUTPUT_ROOT": {
        "type": "str", "category": "📁 存储路径", "label": "输出根目录",
        "default": "/data/output", "description": "输出根目录",
    },
    "MUSIC_DIR": {
        "type": "str", "category": "📁 存储路径", "label": "BGM音乐目录",
        "default": "/data/music",
        "description": "BGM 混音使用的本地音乐源目录（原 LOCAL_MUSIC_DIR 已合并到此项）",
    },
    "YOUTUBE_PODCAST_FONT_CACHE_DIRNAME": {
        "type": "str", "category": "📁 存储路径", "label": "字体缓存目录名",
        "default": "_podcast_font_cache", "readonly": True, "ui_hidden": True,
    },

    # ═══ 📥 下载与网络 ═══
    "DOWNLOAD_WORKERS": {
        "type": "int", "category": "📥 下载与网络", "label": "并发下载线程数",
        "default": 4, "min": 1, "max": 16,
    },
    "REQUEST_DELAY": {
        "type": "float", "category": "📥 下载与网络", "label": "请求间隔(秒)",
        "default": 0.3, "min": 0, "max": 10,
    },
    "REQUEST_TIMEOUT": {
        "type": "int", "category": "📥 下载与网络", "label": "HTTP超时(秒)",
        "default": 300, "min": 10, "max": 3600,
    },
    "MAX_RETRIES": {
        "type": "int", "category": "📥 下载与网络", "label": "最大重试次数",
        "default": 3, "min": 0, "max": 20,
    },
    "AUDIO_DOWNLOAD_CONNECT_TIMEOUT": {
        "type": "int", "category": "📥 下载与网络", "label": "音频连接超时(秒)",
        "default": 20, "min": 5, "max": 120,
    },
    "AUDIO_DOWNLOAD_READ_TIMEOUT": {
        "type": "int", "category": "📥 下载与网络", "label": "音频读取超时(秒)",
        "default": 90, "min": 10, "max": 600,
    },
    "AUDIO_DOWNLOAD_MAX_RETRY_ATTEMPTS": {
        "type": "int", "category": "📥 下载与网络", "label": "音频最大重试次数",
        "default": 12, "min": 1, "max": 50,
    },
    "AUDIO_DOWNLOAD_MAX_TOTAL_SECONDS": {
        "type": "int", "category": "📥 下载与网络", "label": "单章节总耗时上限(秒)",
        "default": 1800, "min": 60, "max": 7200,
    },
    "AUDIO_DOWNLOAD_STUCK_LOG_INTERVAL_SECONDS": {
        "type": "int", "category": "📥 下载与网络", "label": "卡住检测日志间隔(秒)",
        "default": 30, "min": 5, "max": 300,
    },

    # ═══ ⚙️ 流程控制 ═══
    "MAX_PROCESS_COUNT": {
        "type": "int", "category": "⚙️ 流程控制", "label": "最多处理书籍数",
        "default": 10, "min": 0, "max": 100,
        "description": "本次最多成功处理多少本书（0=不限制）",
    },
    "PROJECT_FLAG": {
        "type": "str", "category": "⚙️ 流程控制", "label": "项目标记",
        "default": "", "description": "写入 books.status 防重复处理，空时回退为频道名",
    },
    "TARGET_CATEGORY": {
        "type": "str", "category": "⚙️ 流程控制", "label": "图书分类过滤",
        "default": "文学小说",
        "description": "只处理这些分类的书籍，多个分类用逗号分隔（如：文学小说,悬疑），候选书在所选分类中随机打乱；留空=全部分类",
    },
    "SKIP_EXISTING": {
        "type": "bool", "category": "⚙️ 流程控制", "label": "跳过已存在文件",
        "default": True,
    },
    "FORCE_REPROCESS": {
        "type": "bool", "category": "⚙️ 流程控制", "label": "强制重新处理",
        "default": False,
    },
    "MIN_BOOK_DURATION_SECONDS": {
        "type": "int", "category": "⚙️ 流程控制", "label": "最短音频时长（秒）",
        "default": 1800, "global": True,
        "description": "预估总时长低于此值的书籍将被跳过并从 books 表删除（默认 1800 秒 = 30 分钟）",
    },
    "QUIET_RUNTIME_OUTPUT": {
        "type": "bool", "category": "⚙️ 流程控制", "label": "静默模式",
        "default": True,
    },
    "PRIORITIZE_INTERRUPTED_BOOKS": {
        "type": "bool", "category": "⚙️ 流程控制", "label": "优先恢复中断书籍",
        "default": True,
    },
    "CLEANUP_COMPLETED_SPLIT_STATES": {
        "type": "bool", "category": "⚙️ 流程控制", "label": "清理已完成状态",
        "default": True, "subsection": "清理与磁盘",
    },
    "CLEANUP_INTERMEDIATE_FILES_AFTER_SUCCESS": {
        "type": "bool", "category": "⚙️ 流程控制", "label": "结束后清理中间文件",
        "default": True, "global": True, "subsection": "清理与磁盘",
        "description": "任务结束后（无论成功/失败/中断/跳过）自动删除 book_dir 中的中间文件（章节音频、降噪音频、MP4、封面等），仅保留结果报告和上传回执。断点续跑信息已在数据库中，开启可防止磁盘被残留文件占满",
    },
    "STATE_CLEANUP_TTL_HOURS": {
        "type": "int", "category": "⚙️ 流程控制", "label": "残留状态保留小时数",
        "default": 24, "min": 0, "max": 720, "global": True, "subsection": "清理与磁盘",
        "description": "book_processing_states 中超过该小时数未更新的断点状态会被每小时一次的定时清理删除（默认 24 小时；0 = 关闭定时清理）。书已处理成功（books.status 含该频道）但残留的状态行会被立即清理，不受此值影响",
    },

    # ═══ 🔊 音频处理 ═══
    "ENABLE_DEEPFILTER": {
        "type": "bool", "category": "🔊 音频处理", "label": "启用降噪",
        "default": True,
    },
    "segment_duration_minutes": {
        "type": "int", "category": "🔊 音频处理", "label": "降噪分片时长(分钟)",
        "default": 60, "min": 5, "max": 240,
    },
    "DEEPFILTER_WORKERS": {
        "type": "int", "category": "🔊 音频处理", "label": "降噪并行数",
        "default": 2, "min": 1, "max": 8,
    },
    "ENABLE_BGM_MIX": {
        "type": "bool", "category": "🔊 音频处理", "label": "启用BGM混音",
        "default": True,
    },
    "VOLUME_OFFSET_DB": {
        "type": "int", "category": "🔊 音频处理", "label": "BGM音量偏移(dB)",
        "default": -25, "min": -60, "max": 0,
    },
    "HIGHPASS_FREQ": {
        "type": "int", "category": "🔊 音频处理", "label": "高通滤波频率(Hz)",
        "default": 150, "min": 50, "max": 500,
    },
    "FADE_DURATION_MS": {
        "type": "int", "category": "🔊 音频处理", "label": "淡入淡出(ms)",
        "default": 3000, "min": 0, "max": 10000,
    },
    "MIN_VOLUME_DB": {
        "type": "int", "category": "🔊 音频处理", "label": "最小音量阈值(dB)",
        "default": -40, "min": -80, "max": 0,
    },
    "ENABLE_DYNAMIC_VOLUME": {
        "type": "bool", "category": "🔊 音频处理", "label": "动态音量均衡",
        "default": True,
    },
    "ENABLE_SPECTRAL_SHAPING": {
        "type": "bool", "category": "🔊 音频处理", "label": "频谱塑形增强",
        "default": True,
    },
    "STEREO_OFFSET": {
        "type": "float", "category": "🔊 音频处理", "label": "立体声偏移",
        "default": 0.0, "min": 0, "max": 1,
    },
    "BGM_DUCKING_MODE": {
        "type": "enum", "category": "🔊 音频处理", "label": "BGM降噪模式",
        "default": "sidechain", "options": ["envelope", "sidechain", "sidechain_adaptive"],
        "description": "sidechain=固定阈值侧链压缩；sidechain_adaptive=自适应阈值(按旁白RMS动态计算,比例恒定)；envelope=旧版音量包络跟随",
    },
    "BGM_BASE_GAIN_DB": {
        "type": "int", "category": "🔊 音频处理", "label": "BGM基础增益(dB)",
        "default": -15, "min": -40, "max": 0,
        "description": "sidechain模式下BGM的基础增益，越高越易被Content ID检测（建议-15~-10）",
    },
    "BGM_DUCK_THRESHOLD_DB": {
        "type": "int", "category": "🔊 音频处理", "label": "侧链阈值(dB)",
        "default": -30, "min": -60, "max": 0, "advanced": True,
        "description": "sidechain模式：旁白RMS超过此固定阈值时触发BGM压缩",
    },
    "BGM_DUCK_THRESHOLD_OFFSET_DB": {
        "type": "int", "category": "🔊 音频处理", "label": "自适应阈值偏移(dB)",
        "default": -5, "min": -30, "max": 0, "advanced": True,
        "description": "sidechain_adaptive模式：侧链阈值=旁白RMS+此偏移，使不同章节BGM/旁白比例恒定",
    },
    "BGM_DUCK_RATIO": {
        "type": "int", "category": "🔊 音频处理", "label": "侧链压缩比",
        "default": 8, "min": 1, "max": 20, "advanced": True,
        "description": "BGM被压缩的比率，越高则说话时BGM越安静",
    },
    "BGM_DUCK_ATTACK_MS": {
        "type": "int", "category": "🔊 音频处理", "label": "侧链启动(ms)",
        "default": 5, "min": 1, "max": 100, "advanced": True,
        "description": "旁白开始时BGM被压低的速度",
    },
    "BGM_DUCK_RELEASE_MS": {
        "type": "int", "category": "🔊 音频处理", "label": "侧链释放(ms)",
        "default": 400, "min": 50, "max": 3000, "advanced": True,
        "description": "旁白结束后BGM恢复的速度",
    },
    "BGM_INTRO_OUTRO_SECONDS": {
        "type": "int", "category": "🔊 音频处理", "label": "BGM首尾段(秒)",
        "default": 5, "min": 0, "max": 30,
        "description": "每章首尾各添加N秒纯BGM段(无旁白)，给Content ID提供干净指纹参考(越长越易匹配录音指纹)",
    },
    "LONG_AUDIO_SPLIT_TRIGGER_HOURS": {
        "type": "float", "category": "🔊 音频处理", "label": "分片触发阈值(小时)",
        "default": 11.5, "min": 1, "max": 48,
    },
    "LONG_AUDIO_PART_TARGET_HOURS": {
        "type": "float", "category": "🔊 音频处理", "label": "每片目标时长(小时)",
        "default": 11.0, "min": 0.5, "max": 48,
    },

    # ═══ 🎨 AI 生成 ═══
    "ENABLE_COVER_GENERATION": {
        "type": "bool", "category": "🎨 AI 生成", "label": "启用封面生成",
        "default": True,
    },
    "ENABLE_SEO_GENERATION": {
        "type": "bool", "category": "🎨 AI 生成", "label": "启用SEO生成",
        "default": True,
    },
    "AI_PROVIDERS": {
        "type": "str", "category": "🎨 AI 生成", "label": "AI 供应商列表(JSON)",
        "default": "",
        "description": "JSON：供应商名 → {base_url, api_key, text_api, image_api, image_size, watermark, proxy}。image_api 支持 chat-markdown / openai-images / modelscope-async（异步任务）；image_size（如 1280x720 / 1536x864）用于 modelscope-async 与 openai-images；watermark 可关闭生图水印（如 SenseNova 需 false）。建议在设置页「AI 通道与顺序」面板中可视化编辑，一般无需手改",
        "secret": True, "global": True,
    },
    "AI_TEXT_CHAIN": {
        "type": "str", "category": "🎨 AI 生成", "label": "AI 文本模型顺序",
        "default": "",
        "description": "文本模型调用顺序（从上到下依次尝试，耗尽当前入口重试后才切换下一个），格式 provider:model，逗号或换行分隔；留空则沿用旧字段 AI_API_BASE_URL / AI_TEXT_MODEL / AI_TEXT_MODEL_FALLBACK",
        "global": True,
    },
    "AI_IMAGE_CHAIN": {
        "type": "str", "category": "🎨 AI 生成", "label": "AI 生图模型顺序",
        "default": "",
        "description": "生图模型调用顺序（从上到下依次尝试，耗尽当前入口重试后才切换下一个），格式 provider:model，逗号或换行分隔；留空则沿用旧字段 AI_API_BASE_URL / AI_IMAGE_MODEL",
        "global": True,
    },
    "AI_TEXT_MODEL": {
        "type": "str", "category": "🎨 AI 生成", "label": "AI 文本模型",
        "default": "gpt-6-mini", "ui_hidden": True,
        "description": "旧版单通道文本模型（仅当 AI_TEXT_CHAIN 留空时生效；封面提示词 / SEO / Podcast 文案）",
    },
    "AI_TEXT_MODEL_FALLBACK": {
        "type": "str", "category": "🎨 AI 生成", "label": "AI 文本备选模型",
        "default": "gpt-6", "ui_hidden": True,
        "description": "旧版单通道备选文本模型（仅当 AI_TEXT_CHAIN 留空时生效）",
    },
    "AI_IMAGE_MODEL": {
        "type": "str", "category": "🎨 AI 生成", "label": "AI 生图模型",
        "default": "gpt-image-2.6", "ui_hidden": True,
        "description": "旧版单通道生图模型（仅当 AI_IMAGE_CHAIN 留空时生效）",
    },
    "AI_CONNECT_TIMEOUT": {
        "type": "int", "category": "🎨 AI 生成", "label": "AI 连接超时(秒)",
        "default": 30, "min": 5, "max": 120, "ui_hidden": True,
    },
    "AI_TEXT_TIMEOUT": {
        "type": "int", "category": "🎨 AI 生成", "label": "AI 文本读取超时(秒)",
        "default": 120, "min": 10, "max": 600, "ui_hidden": True,
    },
    "AI_IMAGE_TIMEOUT": {
        "type": "int", "category": "🎨 AI 生成", "label": "AI 生图读取超时(秒)",
        "default": 300, "min": 30, "max": 900, "ui_hidden": True,
    },
    "AI_MAX_RETRIES": {
        "type": "int", "category": "🎨 AI 生成", "label": "AI 最大重试次数",
        "default": 3, "min": 1, "max": 10, "ui_hidden": True,
    },

    # ═══ 📺 YouTube 上传 ═══
    # ── 核心上传 ──
    "YOUTUBE_CHANNEL_NAME": {
        "type": "str", "category": "📺 YouTube 上传", "label": "YouTube 频道名",
        "default": "", "description": "当前绑定的 YouTube 频道名", "readonly": True,
    },
    "ENABLE_YOUTUBE_UPLOAD": {
        "type": "bool", "category": "📺 YouTube 上传", "label": "启用上传",
        "default": True,
    },
    "YOUTUBE_PRIVACY_STATUS": {
        "type": "enum", "category": "📺 YouTube 上传", "label": "发布隐私",
        "default": "schedule", "options": ["private", "unlisted", "public", "schedule"],
    },
    "YOUTUBE_SCHEDULE_AFTER_HOURS": {
        "type": "int", "category": "📺 YouTube 上传", "label": "预约延迟(小时)",
        "default": 24, "min": 1, "max": 720,
    },
    "YOUTUBE_DAILY_PUBLISH_LIMIT": {
        "type": "int", "category": "📺 YouTube 上传", "label": "每日发布上限",
        "default": 3, "min": 1, "max": 50,
    },
    "YOUTUBE_CATEGORY_ID": {
        "type": "str", "category": "📺 YouTube 上传", "label": "视频分类ID",
        "default": "", "description": "留空=自动",
    },
    "YOUTUBE_UPLOAD_PROXIES": {
        "type": "str", "category": "📺 YouTube 上传", "label": "频道代理",
        "default": "",
        "description": "本频道的 SOCKS5 代理地址（如 socks5://[ipv6]:1080），留空则直连",
        "secret": True,
    },

    # ── 视频封装 ──
    "ENABLE_VIDEO_GENERATION": {
        "type": "bool", "category": "📺 YouTube 上传", "label": "启用MP4封装",
        "default": True,
    },
    "VIDEO_RESOLUTION": {
        "type": "enum", "category": "📺 YouTube 上传", "label": "视频分辨率",
        "default": "1080p", "options": ["720p", "1080p"],
    },
    "AUDIO_BITRATE_KBPS": {
        "type": "int", "category": "📺 YouTube 上传", "label": "音频码率(kbps)",
        "default": 96, "min": 32, "max": 320,
        "description": "混音/降噪/封装输出的音频码率。源音频约 124kbps，192k 属无效膨胀；96k 可省约一半上传流量（代理按双向计费）",
    },
    "VIDEO_X264_PRESET": {
        "type": "enum", "category": "📺 YouTube 上传", "label": "视频编码预设",
        "default": "veryfast", "options": ["ultrafast", "superfast", "veryfast", "faster", "fast", "medium"],
        "description": "x264 编码速度预设。veryfast 在静态封面上视频流约为 ultrafast 的 1/5，编码耗时仅增加数秒/10分钟",
    },
    "VIDEO_X264_CRF": {
        "type": "int", "category": "📺 YouTube 上传", "label": "视频 CRF 质量",
        "default": 26, "min": 16, "max": 51,
        "description": "x264 恒定质量因子（0~51，数值越大体积越小）；默认 26，静态封面 26~30 观感无明显差异，超过 35 渐变背景易出现色带",
    },
    "VIDEO_KEYFRAME_INTERVAL": {
        "type": "int", "category": "📺 YouTube 上传", "label": "关键帧间隔(秒)",
        "default": 600, "min": 1, "max": 3600,
        "description": "静态封面视频的关键帧间隔（1fps 下即帧数）。设大值可显著降低视频流码率",
    },

    # ═══ 📦 音频缓存（三级取源：HF → TG → 掌阅直链） ═══
    # ── 🤗 HF 音频缓存（第一级，优先尝试） ──
    "ENABLE_HF_AUDIO_CACHE": {
        "type": "bool", "category": "📦 音频缓存（HF → TG）", "label": "启用HF音频缓存",
        "default": True,
        "description": "三级取源第一级：优先从 Hugging Face 数据集直链下载已降噪章节音频（跳过原始下载与 DeepFilter）；未命中或失败自动回退 TG 缓存 → 掌阅直链",
        "global": True,
    },
    "HF_AUDIO_REPO": {
        "type": "str", "category": "📦 音频缓存（HF → TG）", "label": "HF 数据集仓库",
        "default": "PeterllTaylor/tg-aduio", "global": True,
        "description": "音频缓存所在 Hugging Face dataset 仓库（key 布局 audio/<book_id>/<chapter_id>.mp3，与 audiobook_chapters 表一一对应）",
    },
    "HF_AUDIO_REVISION": {
        "type": "str", "category": "📦 音频缓存（HF → TG）", "label": "HF 分支/版本",
        "default": "main", "global": True,
        "description": "数据集 revision（分支、tag 或 commit SHA），默认 main",
    },
    "HF_AUDIO_TOKEN": {
        "type": "str", "category": "📦 音频缓存（HF → TG）", "label": "HF 只读 Token",
        "default": "", "secret": True, "global": True,
        "description": "可选。公开仓库匿名即可下载，留空即可；填写后以 Bearer 方式附带（更高限速或私有仓库需要）",
    },
    "HF_AUDIO_TIMEOUT_SECONDS": {
        "type": "int", "category": "📦 音频缓存（HF → TG）", "label": "HF 下载超时(秒)",
        "default": 300, "min": 10, "max": 1800, "global": True,
        "description": "单次 HF 章节音频下载的读取超时（秒），超时/断流后按断点续传重试",
    },
    # ── 📦 Telegram 音频缓存（第二级，HF 未命中时回退） ──
    "ENABLE_TG_AUDIO_CACHE": {
        "type": "bool", "category": "📦 音频缓存（HF → TG）", "label": "启用TG音频缓存",
        "default": True,
        "description": "启用后，已上传到 Telegram 的章节将直接从 TG 下载已降噪音频，跳过原始下载和 DeepFilter",
        "global": True,
    },
    "TG_BOT_TOKEN": {
        "type": "str", "category": "📦 音频缓存（HF → TG）", "label": "TG Bot Token",
        "default": "", "secret": True, "global": True,
        "description": "Telegram Bot Token，支持逗号分隔的多个 Token 实现多 Bot 轮换下载（如：token1,token2,token3）。每个文件用上传时记录的 bot_user_id 匹配对应的 Token 下载，避免单 Bot 触发 TG API 限流",
    },
    "ONLY_TG_CACHED_BOOKS": {
        "type": "bool", "category": "📦 音频缓存（HF → TG）", "label": "仅TG缓存完整书",
        "default": False,
        "description": "启用后，只处理所有章节音频均已DF降噪并上传到TG的书籍（通常由「仅TG缓存完整书」任务按钮自动设置，无需手动开启）",
        "global": True,
    },
    "TG_SERIAL_DOWNLOAD": {
        "type": "bool", "category": "📦 音频缓存（HF → TG）", "label": "串行下载",
        "default": True,
        "description": "启用后，TG 音频逐个串行下载（一次只下载一个章节），避免并发请求触发 Telegram API 限流或 DNS 解析失败",
        "global": True,
    },
    "TG_DOWNLOAD_INTERVAL_SECONDS": {
        "type": "int", "category": "📦 音频缓存（HF → TG）", "label": "下载间隔(秒)",
        "default": 5, "min": 0, "max": 60,
        "description": "每完成一个 TG 章节下载后，等待多少秒再下载下一个（防止请求过快被 Telegram 限流）",
        "global": True,
    },

    # ── 本地化 ──
    "YOUTUBE_DEFAULT_LANGUAGE": {
        "type": "str", "category": "📺 YouTube 上传", "label": "默认语言",
        "default": "zh-CN",
    },
    "ENABLE_YOUTUBE_TRADITIONAL_LOCALIZATION": {
        "type": "bool", "category": "📺 YouTube 上传", "label": "繁体本地化",
        "default": True,
    },
    "YOUTUBE_LOCALIZATION_LOCALES": {
        "type": "str", "category": "📺 YouTube 上传", "label": "本地化地区",
        "default": "zh-TW,zh-HK,zh-SG,zh-Hant", "advanced": True,
    },
    "YOUTUBE_TRADITIONAL_LOCALE": {
        "type": "str", "category": "📺 YouTube 上传", "label": "主要繁体地区",
        "default": "zh-TW",
    },
    "YOUTUBE_TRADITIONAL_OPENCC_CONFIG": {
        "type": "str", "category": "📺 YouTube 上传", "label": "OpenCC配置",
        "default": "s2t", "advanced": True,
    },
    "ENABLE_AUTO_INSTALL_OPENCC": {
        "type": "bool", "category": "📺 YouTube 上传", "label": "自动安装OpenCC",
        "default": True, "advanced": True,
    },

    # ── 标签 ──
    "APPEND_TAGS_TO_TITLE": {
        "type": "bool", "category": "📺 YouTube 上传", "label": "标签追加到标题",
        "default": False,
    },
    "APPEND_TAGS_TO_DESC": {
        "type": "bool", "category": "📺 YouTube 上传", "label": "标签追加到描述",
        "default": True,
    },

    # ── Podcast ──
    "ENABLE_YOUTUBE_PODCAST_RUNTIME": {
        "type": "bool", "category": "📺 YouTube 上传", "label": "启用Podcast",
        "default": True,
    },
    "ENABLE_YOUTUBE_PODCAST_UNIFIED_SHOW": {
        "type": "bool", "category": "📺 YouTube 上传", "label": "统一Show",
        "default": True,
    },
    "ENABLE_YOUTUBE_PODCAST_SPLIT_PLAYLIST": {
        "type": "bool", "category": "📺 YouTube 上传", "label": "分片播放列表",
        "default": True,
    },
    "YOUTUBE_PODCAST_SHOW_TITLE_TEMPLATE": {
        "type": "str", "category": "📺 YouTube 上传", "label": "Show标题模板",
        "default": "{channel_name}｜长篇有声书全集",
    },
    "YOUTUBE_PODCAST_IMAGE_SIZE": {
        "type": "int", "category": "📺 YouTube 上传", "label": "封面尺寸(像素)",
        "default": 2048, "min": 512, "max": 4096,
    },
    "YOUTUBE_PODCAST_IMAGE_MAX_BYTES": {
        "type": "int", "category": "📺 YouTube 上传", "label": "封面大小上限(字节)",
        "default": 2097152, "readonly": True, "ui_hidden": True,
    },
    "YOUTUBE_PODCAST_AI_RETRY_BASE_SECONDS": {
        "type": "float", "category": "📺 YouTube 上传", "label": "AI重试间隔(秒)",
        "default": 30.0, "min": 5, "max": 120,
    },
    "YOUTUBE_PODCAST_YT_RETRIES": {
        "type": "int", "category": "📺 YouTube 上传", "label": "YT重试次数",
        "default": 5, "min": 0, "max": 20,
    },
    "YOUTUBE_PODCAST_YT_RETRY_BASE_SECONDS": {
        "type": "float", "category": "📺 YouTube 上传", "label": "YT重试间隔(秒)",
        "default": 3.0, "min": 1, "max": 30,
    },

    # ═══ 🛰️ HF 外包 ═══
    "VPS_RELAY_URL": {
        "type": "str", "category": "🛰️ HF 外包", "label": "VPS中继地址",
        "default": "",
        "description": "HF 外包 VPS 中继调度器地址（如 http://VPS_IP:38080），用于任务投递和调度控制",
        "secret": True, "global": True,
    },
}


# 频道专属 Key（这些配置需要按频道独立设置，不进全局）
CHANNEL_SPECIFIC_KEYS = {
    "YOUTUBE_CHANNEL_NAME",   # 频道名（只读，自动绑定）
    "PROJECT_FLAG",           # 项目标记
    "TARGET_CATEGORY",        # 图书分类过滤
    "MAX_PROCESS_COUNT",      # 最多处理书籍数
    "VOLUME_OFFSET_DB",       # BGM 音量偏移
    "BGM_DUCKING_MODE",       # BGM 降噪模式（sidechain/envelope）
    "BGM_BASE_GAIN_DB",       # BGM 基础增益（sidechain 模式）
    "BGM_INTRO_OUTRO_SECONDS",  # BGM 首尾段时长（Content ID 参考）
    # YouTube 上传相关（每频道独立配置）
    "YOUTUBE_UPLOAD_PROXIES",  # 频道级 SOCKS5 代理
    "YOUTUBE_PRIVACY_STATUS",
    "YOUTUBE_SCHEDULE_AFTER_HOURS",
    "YOUTUBE_DAILY_PUBLISH_LIMIT",
    "YOUTUBE_CATEGORY_ID",
}

# 全局共享配置键列表：除了频道专属 Key 外，其余所有 Key 均为全局共享
# 原因：绝大部分配置在所有频道间保持一致，没必要每个频道重复设置
GLOBAL_CONFIG_KEYS = [k for k in CONFIG_SCHEMA if k not in CHANNEL_SPECIFIC_KEYS]

# 按分类分组的配置
def get_config_by_category() -> dict[str, list[dict]]:
    """返回按分类分组的配置 schema。"""
    result: dict[str, list[dict]] = {}
    for key, schema in CONFIG_SCHEMA.items():
        cat = schema.get("category", "其他")
        entry = {"key": key, **schema}
        result.setdefault(cat, []).append(entry)
    return result

# 默认配置字典
DEFAULT_CONFIG = {k: v["default"] for k, v in CONFIG_SCHEMA.items()}


def coerce_value(key: str, value):
    """将输入值转换为 schema 要求的类型。"""
    schema = CONFIG_SCHEMA.get(key)
    if not schema:
        return value

    vtype = schema.get("type", "str")
    if value is None:
        return schema.get("default")

    try:
        if vtype == "int":
            return int(value)
        elif vtype == "float":
            return float(value)
        elif vtype == "bool":
            if isinstance(value, bool):
                return value
            return str(value).strip().lower() in ("true", "1", "yes", "on")
        elif vtype == "enum":
            options = schema.get("options", [])
            val = str(value).strip()
            if options and val not in options:
                return schema.get("default")
            return val
        else:
            return str(value)
    except (ValueError, TypeError):
        return schema.get("default")