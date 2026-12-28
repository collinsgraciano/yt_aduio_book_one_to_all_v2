-- 频道名唯一性（不区分大小写、忽略首尾空格）：
-- 原 UNIQUE(channel_name) 只保证完全一致，「Abc」与「abc」可同时存在；
-- 应用层已禁止同名频道，这里再增加数据库级唯一索引兜底（含并发创建场景）。
CREATE UNIQUE INDEX IF NOT EXISTS uq_channels_channel_name_ci
    ON public.channels (lower(btrim(channel_name)));
