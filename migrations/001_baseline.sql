-- ═══════════════════════════════════════════════════════════
-- 001_baseline —— 基线迁移：与旧版 main.py lifespan 内联 DDL 等价（全部幂等）
-- ═══════════════════════════════════════════════════════════
-- 说明：
--   - 已存在的生产库、新库都可以安全执行（CREATE ... IF NOT EXISTS / ADD COLUMN IF NOT EXISTS）
--   - 后续结构变更一律新增 migrations/NNN_<name>.sql，不要修改已应用的迁移文件
--   - 执行器：backend/migrations.py（记录到 public.schema_migrations）

-- ── 1. run_tasks ──
ALTER TABLE public.run_tasks ADD COLUMN IF NOT EXISTS updated_at timestamptz NOT NULL DEFAULT now();

-- ── 2. global_settings ──
ALTER TABLE public.global_settings ALTER COLUMN is_secret DROP NOT NULL;

-- ── 3. books ──
ALTER TABLE public.books ADD COLUMN IF NOT EXISTS category text;
ALTER TABLE public.books ADD COLUMN IF NOT EXISTS total_chapters integer;
ALTER TABLE public.books ADD COLUMN IF NOT EXISTS note text;
ALTER TABLE public.books ADD COLUMN IF NOT EXISTS book_status varchar(50) DEFAULT 'pending';

-- ── 4. audiobook_chapters（TG 缓存 + Worker 认领机制）──
ALTER TABLE public.audiobook_chapters ADD COLUMN IF NOT EXISTS telegram_file_id text;
ALTER TABLE public.audiobook_chapters ADD COLUMN IF NOT EXISTS telegram_message_id bigint;
ALTER TABLE public.audiobook_chapters ADD COLUMN IF NOT EXISTS upload_status varchar(50) DEFAULT 'pending';
ALTER TABLE public.audiobook_chapters ADD COLUMN IF NOT EXISTS uploaded_at timestamptz;
ALTER TABLE public.audiobook_chapters ADD COLUMN IF NOT EXISTS telegram_bot_id integer;
ALTER TABLE public.audiobook_chapters ADD COLUMN IF NOT EXISTS telegram_bot_user_id bigint;
ALTER TABLE public.audiobook_chapters ADD COLUMN IF NOT EXISTS worker_id varchar(100);
ALTER TABLE public.audiobook_chapters ADD COLUMN IF NOT EXISTS claimed_at timestamptz;
ALTER TABLE public.audiobook_chapters ADD COLUMN IF NOT EXISTS error_message text;

-- ── 5. channels ──
ALTER TABLE public.channels ADD COLUMN IF NOT EXISTS proxy text;
ALTER TABLE public.channels ADD COLUMN IF NOT EXISTS group_name text NOT NULL DEFAULT '';

-- ── 6. 索引 ──
CREATE INDEX IF NOT EXISTS idx_audiobook_chapters_book_id ON public.audiobook_chapters(book_id);
CREATE INDEX IF NOT EXISTS idx_audiobook_chapters_upload_status ON public.audiobook_chapters(upload_status);
CREATE INDEX IF NOT EXISTS idx_chapters_book_status ON public.audiobook_chapters(book_id, upload_status);
CREATE INDEX IF NOT EXISTS idx_books_category ON public.books(category);
CREATE INDEX IF NOT EXISTS idx_books_book_status ON public.books(book_status);
CREATE INDEX IF NOT EXISTS idx_books_created_at ON public.books(created_at DESC);
CREATE INDEX IF NOT EXISTS idx_chapters_book_stats ON public.audiobook_chapters(book_id) INCLUDE (upload_status, telegram_bot_user_id);
CREATE INDEX IF NOT EXISTS idx_run_task_logs_task_id_id ON public.run_task_logs(task_id, id);

-- ── 7. hf_jobs（HF 外包任务队列）──
CREATE TABLE IF NOT EXISTS public.hf_jobs (
    job_id        serial PRIMARY KEY,
    job_type      varchar(50) NOT NULL,
    book_id       text,
    channel_name  text,
    status        varchar(50) DEFAULT 'pending',
    worker_id     varchar(100),
    claimed_at    timestamptz,
    result        jsonb,
    error_message text,
    retry_count   integer NOT NULL DEFAULT 0,
    created_at    timestamptz NOT NULL DEFAULT now(),
    finished_at   timestamptz
);
ALTER TABLE public.hf_jobs ADD COLUMN IF NOT EXISTS params jsonb;
ALTER TABLE public.hf_jobs ADD COLUMN IF NOT EXISTS heartbeat_at timestamptz;
CREATE INDEX IF NOT EXISTS idx_hf_jobs_status ON public.hf_jobs(status);
CREATE INDEX IF NOT EXISTS idx_hf_jobs_type_status ON public.hf_jobs(job_type, status);
CREATE INDEX IF NOT EXISTS idx_hf_jobs_channel ON public.hf_jobs(channel_name);
CREATE INDEX IF NOT EXISTS idx_hf_jobs_heartbeat ON public.hf_jobs(status, heartbeat_at);

-- 活跃任务部分唯一索引：同一 (book_id, channel_name) 同时只允许一个 pending/processing 任务。
-- 若历史数据中已存在重复活跃任务，索引创建失败会被捕获并提示，不阻塞启动（清理后重启即可补建）。
DO $$
BEGIN
    CREATE UNIQUE INDEX IF NOT EXISTS uq_hf_jobs_active_book_channel
        ON public.hf_jobs (book_id, channel_name)
        WHERE job_type = 'tg_cache_pipeline' AND status IN ('pending', 'processing');
EXCEPTION WHEN unique_violation THEN
    RAISE NOTICE 'uq_hf_jobs_active_book_channel 未创建：已存在重复的活跃任务，请先清理后重启';
END $$;

-- ── 8. hf_worker_stats（Worker 业绩统计）──
CREATE TABLE IF NOT EXISTS public.hf_worker_stats (
    worker_id      varchar(100) PRIMARY KEY,
    worker_type    varchar(50),
    total_jobs     integer NOT NULL DEFAULT 0,
    success_jobs   integer NOT NULL DEFAULT 0,
    failed_jobs    integer NOT NULL DEFAULT 0,
    total_seconds  bigint NOT NULL DEFAULT 0,
    last_job_at    timestamptz,
    last_seen_at   timestamptz,
    created_at     timestamptz NOT NULL DEFAULT now(),
    updated_at     timestamptz NOT NULL DEFAULT now()
);

-- ── 9. scheduled_tasks（定时任务）──
CREATE TABLE IF NOT EXISTS public.scheduled_tasks (
    schedule_id      serial PRIMARY KEY,
    name             text NOT NULL DEFAULT '',
    channel_name     text NOT NULL,
    cron_expr        text NOT NULL,
    category         text NOT NULL DEFAULT '',
    is_enabled       boolean NOT NULL DEFAULT true,
    last_run_at      timestamptz,
    last_run_status  varchar(50),
    last_run_message text,
    next_run_at      timestamptz,
    schedule_mode    varchar(20) NOT NULL DEFAULT 'cron',
    random_start     varchar(5) NOT NULL DEFAULT '',
    random_end       varchar(5) NOT NULL DEFAULT '',
    created_at       timestamptz NOT NULL DEFAULT now(),
    updated_at       timestamptz NOT NULL DEFAULT now()
);
ALTER TABLE public.scheduled_tasks ADD COLUMN IF NOT EXISTS config_overrides jsonb;
ALTER TABLE public.scheduled_tasks ADD COLUMN IF NOT EXISTS group_name text NOT NULL DEFAULT '';
ALTER TABLE public.scheduled_tasks ADD COLUMN IF NOT EXISTS claimed_at timestamptz;
CREATE INDEX IF NOT EXISTS idx_scheduled_tasks_next_run ON public.scheduled_tasks(next_run_at) WHERE is_enabled = true;
CREATE INDEX IF NOT EXISTS idx_scheduled_tasks_channel ON public.scheduled_tasks(channel_name);
