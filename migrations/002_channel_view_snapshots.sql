-- ═══════════════════════════════════════════════════════════
-- 002_channel_view_snapshots —— 频道播放量每日快照
-- 每个频道每天一条记录，保存抓取时刻的累计总播放/订阅/视频数。
-- 日播放 = 本次累计 - 上一次快照；近7天播放 = 本次累计 - 7天前（或更早最近一次）快照。
-- ═══════════════════════════════════════════════════════════

CREATE TABLE IF NOT EXISTS public.channel_view_snapshots (
    channel_name  text NOT NULL,
    stat_date     date NOT NULL,
    total_views   bigint  NOT NULL DEFAULT 0,
    total_subs    bigint,
    total_videos  integer,
    fetched_at    timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (channel_name, stat_date)
);

CREATE INDEX IF NOT EXISTS idx_channel_view_snapshots_date
    ON public.channel_view_snapshots (stat_date DESC);
