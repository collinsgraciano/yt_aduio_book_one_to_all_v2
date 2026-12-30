-- ═══════════════════════════════════════════════════════════
-- 007_oauth_auto_channel_name —— 授权后获取 YouTube 频道名 / 自动创建频道
-- 1) channels.youtube_channel_id：记录频道绑定的 YouTube 频道 ID，用于重复添加检测
--    （同一个 YouTube 账号即使填了不同的频道名，也能识别出已存在）
-- 2) oauth_states.mode / payload：支持「不填频道名，先授权再自动获取频道名创建」的
--    预授权流程（pending 模式下 payload 保存 client_secret / 代理 / 显示名等表单数据）
-- ═══════════════════════════════════════════════════════════
ALTER TABLE public.channels ADD COLUMN IF NOT EXISTS youtube_channel_id text;

CREATE INDEX IF NOT EXISTS idx_channels_youtube_channel_id
    ON public.channels (youtube_channel_id)
    WHERE youtube_channel_id IS NOT NULL;

ALTER TABLE public.oauth_states ADD COLUMN IF NOT EXISTS mode text NOT NULL DEFAULT 'channel';
ALTER TABLE public.oauth_states ADD COLUMN IF NOT EXISTS payload jsonb;
