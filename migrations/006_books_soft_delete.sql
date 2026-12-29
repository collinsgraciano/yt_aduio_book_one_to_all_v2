-- ═══════════════════════════════════════════════════════════
-- 006_books_soft_delete —— 书籍回收站（软删除）
-- 删除书籍时不物理删除记录，仅写入 deleted_at 标记并保留原书籍信息；
-- 还原时清除 deleted_at 即回到原书籍列表。
-- ═══════════════════════════════════════════════════════════
ALTER TABLE public.books ADD COLUMN IF NOT EXISTS deleted_at timestamptz;

CREATE INDEX IF NOT EXISTS idx_books_deleted_at ON public.books(deleted_at);
-- 正常书籍列表（deleted_at IS NULL）按创建时间倒序分页
CREATE INDEX IF NOT EXISTS idx_books_active_created_at
    ON public.books(created_at DESC) WHERE deleted_at IS NULL;
