-- ═══════════════════════════════════════════════════════════
-- 003_channel_rename_cascade —— 支持频道改名
-- channel_configs.channel_name 外键改为 ON UPDATE CASCADE，
-- 频道改名时更新 channels.channel_name 后配置行自动跟随；
-- 其余引用 channel_name / project_flag 的表由 channel_service
-- 在同一个事务内显式同步更新。
-- ═══════════════════════════════════════════════════════════

DO $$
DECLARE r record;
BEGIN
    FOR r IN
        SELECT conname
        FROM pg_constraint
        WHERE conrelid = 'public.channel_configs'::regclass
          AND contype = 'f'
    LOOP
        EXECUTE format('ALTER TABLE public.channel_configs DROP CONSTRAINT %I', r.conname);
    END LOOP;

    ALTER TABLE public.channel_configs
        ADD CONSTRAINT channel_configs_channel_name_fkey
        FOREIGN KEY (channel_name) REFERENCES public.channels(channel_name)
        ON DELETE CASCADE ON UPDATE CASCADE;
END $$;
