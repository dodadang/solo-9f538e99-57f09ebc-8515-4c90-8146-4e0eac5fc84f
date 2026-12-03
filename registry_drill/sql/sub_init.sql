-- 订阅库初始化：先建好表结构（逻辑复制不同步 DDL），再创建订阅。
-- 旧主库的 primary_init.sql 已预先创建复制槽 reg_slot，这里直接挂接（create_slot=false），
-- 避免两端都尝试建槽产生竞态。

CREATE TABLE IF NOT EXISTS pub_records (
    id          bigint PRIMARY KEY,
    content     text   NOT NULL,
    written_by  text   NOT NULL DEFAULT 'old_primary',
    created_at  timestamptz NOT NULL DEFAULT now()
);

-- 订阅库本地序列：切主成功后由应用执行 setval 抬升，作为新主的发号源
CREATE SEQUENCE IF NOT EXISTS reg_seq;

CREATE TABLE IF NOT EXISTS seq_ledger (
    id           bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    seq_value    bigint NOT NULL,
    kind         text   NOT NULL CHECK (kind IN ('committed', 'rolled_back')),
    note         text,
    logged_at    timestamptz NOT NULL DEFAULT now()
);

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

-- 写围栏对象与旧主保持同构（该库转正后围栏默认不武装，仅为结构一致/便于重置）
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
        RAISE EXCEPTION 'write fence is armed'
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

CREATE SUBSCRIPTION reg_sub
    CONNECTION 'host=db_primary port=5432 dbname=registry user=drill password=drill'
    PUBLICATION reg_pub
    WITH (slot_name = reg_slot, create_slot = false);
