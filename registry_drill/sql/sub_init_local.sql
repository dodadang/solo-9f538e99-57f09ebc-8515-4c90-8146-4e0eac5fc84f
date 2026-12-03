-- 本地（非 Docker）演练用：订阅库初始化，连接串指向本机 5544。
-- 表结构部分与 sub_init.sql 完全相同，仅 SUBSCRIPTION 的连接串不同。
CREATE TABLE IF NOT EXISTS pub_records (
    id          bigint PRIMARY KEY,
    content     text   NOT NULL,
    written_by  text   NOT NULL DEFAULT 'old_primary',
    created_at  timestamptz NOT NULL DEFAULT now()
);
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

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_subscription WHERE subname = 'reg_sub') THEN
        CREATE SUBSCRIPTION reg_sub
            CONNECTION 'host=127.0.0.1 port=5544 dbname=registry user=drill'
            PUBLICATION reg_pub
            WITH (slot_name = reg_slot, create_slot = false);
    END IF;
END $$;
