-- 旧主库初始化：发布记录表 + 取号台账 + 切主日志 + 逻辑发布
-- 由 docker-entrypoint-initdb.d 在首次建库时执行（库内还没有任何业务对象）。

-- 1. 发布记录表（内置一张发布记录表，随逻辑复制同步到订阅库）
CREATE TABLE IF NOT EXISTS pub_records (
    id          bigint PRIMARY KEY,                 -- 取自 reg_seq 的自增编号
    content     text   NOT NULL,
    written_by  text   NOT NULL DEFAULT 'old_primary',
    created_at  timestamptz NOT NULL DEFAULT now()
);

-- 自增序列；序列本身不会被逻辑复制，订阅库由 sub_init.sql 单独建同名序列
CREATE SEQUENCE IF NOT EXISTS reg_seq;

-- 2. 取号台账：每次 nextval 都在此留痕。
--    关键点：回滚的取号不会留在 pub_records（整笔事务回滚），
--    但“模拟取号后回滚”会用一笔独立的已提交事务把号记入此表，
--    因此台账（随复制同步）保留了“曾经发出过的最大号”，切主时据此抬高新主序列。
CREATE TABLE IF NOT EXISTS seq_ledger (
    id           bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    seq_value    bigint NOT NULL,
    kind         text   NOT NULL CHECK (kind IN ('committed', 'rolled_back')),
    note         text,
    logged_at    timestamptz NOT NULL DEFAULT now()
);

-- 3. 切主日志：只写在当前主库、不纳入发布，仅本地可见
CREATE TABLE IF NOT EXISTS switchover_log (
    id           bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    round        int    NOT NULL,
    result       text   NOT NULL CHECK (result IN ('success', 'timeout')),
    deadline_ms  int    NOT NULL,
    stopped_ms   bigint,
    max_issued   bigint,
    target_lsn   pg_lsn,
    detail       text,
    created_at   timestamptz NOT NULL DEFAULT now()
);

-- 4. 逻辑发布：只发布需要同步的两张业务表
SELECT pg_create_logical_replication_slot('reg_slot', 'pgoutput')
WHERE NOT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = 'reg_slot');

DROP PUBLICATION IF EXISTS reg_pub;
CREATE PUBLICATION reg_pub FOR TABLE pub_records, seq_ledger;

-- 5. 旧主写围栏（纯本地表，不纳入发布）：切主成功后应用把 fenced 置 true，
--    触发器即拒绝所有对业务表的迟到写入，防止“接单后挂起、切主后补写旧主”的脑裂。
CREATE TABLE IF NOT EXISTS write_fence (
    id          int PRIMARY KEY DEFAULT 1,
    fenced      boolean NOT NULL DEFAULT false,
    since_round int,
    CONSTRAINT write_fence_singleton CHECK (id = 1)
);
INSERT INTO write_fence(id, fenced) VALUES (1, false)
ON CONFLICT (id) DO NOTHING;

CREATE OR REPLACE FUNCTION reg_write_fence_guard() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (SELECT 1 FROM write_fence WHERE id = 1 AND fenced) THEN
        RAISE EXCEPTION 'old primary write fence is armed (round %)',
            COALESCE((SELECT since_round FROM write_fence WHERE id = 1), 0)
            USING ERRCODE = 'check_violation';
    END IF;
    RETURN NEW;
END $$;

DO $$
DECLARE t text;
BEGIN
    FOREACH t IN ARRAY ARRAY['pub_records', 'seq_ledger'] LOOP
        IF NOT EXISTS (
            SELECT 1 FROM pg_trigger
            WHERE tgname = 'trg_reg_write_fence_' || t
        ) THEN
            EXECUTE format(
                'CREATE TRIGGER trg_reg_write_fence_%I '
                'BEFORE INSERT OR UPDATE OR DELETE ON %I '
                'FOR EACH ROW EXECUTE FUNCTION reg_write_fence_guard()', t, t);
        END IF;
    END LOOP;
END $$;
