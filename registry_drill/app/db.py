"""PostgreSQL 访问层：两个库各自一个连接池，所有 SQL 集中在此。"""
from __future__ import annotations

import os
from contextlib import contextmanager

import psycopg
import psycopg_pool
from psycopg.rows import dict_row

PRIMARY_DSN = os.environ.get(
    "PRIMARY_DSN", "host=127.0.0.1 port=5544 dbname=registry user=drill password=drill"
)
SUB_DSN = os.environ.get(
    "SUB_DSN", "host=127.0.0.1 port=5545 dbname=registry user=drill password=drill"
)

# 应用幂等初始化用的建表/发布语句（与 sql/ 下的 init 脚本保持同构，
# 供无 Docker、由 scripts/dev_run.sh 拉起的裸实例使用）。
SCHEMA_SQL = """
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
"""


class DB:
    def __init__(self, name: str, dsn: str):
        self.name = name
        self.dsn = dsn
        self.pool = psycopg_pool.ConnectionPool(dsn, min_size=1, max_size=5, open=False)

    def open(self) -> None:
        self.pool.open(wait=True)

    def close(self) -> None:
        self.pool.close()

    @contextmanager
    def conn(self):
        with self.pool.connection() as c:
            yield c

    @contextmanager
    def autocommit_conn(self):
        # CREATE/DROP SUBSCRIPTION 不能在事务块中执行，必须 autocommit。
        # 关键：退出时必须把 autocommit 还原为 False，否则该连接归还池中后，
        # 后续普通事务借到它会处于自动提交模式，使显式 rollback 失效。
        with self.pool.connection() as c:
            saved = c.autocommit
            c.autocommit = True
            try:
                yield c
            finally:
                c.autocommit = saved

    def ping(self) -> bool:
        try:
            with self.conn() as c, c.cursor() as cur:
                cur.execute("SELECT 1")
            return True
        except Exception:
            return False

    # ---------- 幂等建库（裸实例场景） ----------
    def ensure_schema(self) -> None:
        with self.conn() as c:
            c.execute(SCHEMA_SQL)
            c.commit()

    # ---------- 发布 / 订阅 ----------
    def ensure_publication(self) -> None:
        # 幂等且非破坏式：已存在则不动，避免 DROP 发布打断已挂载的订阅
        with self.conn() as c, c.cursor() as cur:
            cur.execute(
                "SELECT 1 FROM pg_replication_slots WHERE slot_name='reg_slot'"
            )
            if cur.fetchone() is None:
                cur.execute(
                    "SELECT pg_create_logical_replication_slot('reg_slot','pgoutput')"
                )
            cur.execute("SELECT 1 FROM pg_publication WHERE pubname='reg_pub'")
            if cur.fetchone() is None:
                cur.execute(
                    "CREATE PUBLICATION reg_pub FOR TABLE pub_records, seq_ledger"
                )
            c.commit()

    def ensure_subscription(self, primary_dsn: str) -> None:
        # CREATE SUBSCRIPTION 的 CONNECTION 子句不接受绑定参数，
        # 用 psycopg 的 SQL 字面量转义后内联（DSN 来自受信的本地配置）。
        from psycopg import sql
        with self.autocommit_conn() as c, c.cursor() as cur:
            cur.execute("SELECT 1 FROM pg_subscription WHERE subname='reg_sub'")
            if cur.fetchone() is None:
                cur.execute(
                    sql.SQL(
                        "CREATE SUBSCRIPTION reg_sub CONNECTION {} "
                        "PUBLICATION reg_pub "
                        "WITH (slot_name='reg_slot', create_slot=false)"
                    ).format(sql.Literal(primary_dsn))
                )

    def subscription_enabled(self) -> bool | None:
        """返回订阅是否启用；该库不是订阅库（无订阅）时返回 None。"""
        with self.conn() as c, c.cursor(row_factory=dict_row) as cur:
            cur.execute(
                "SELECT subenabled FROM pg_subscription WHERE subname='reg_sub'"
            )
            row = cur.fetchone()
            return None if row is None else row["subenabled"]

    def set_subscription(self, enable: bool) -> None:
        action = "ENABLE" if enable else "DISABLE"
        with self.conn() as c:
            c.execute(f"ALTER SUBSCRIPTION reg_sub {action}")
            c.commit()

    # ---------- 写入 ----------
    def insert_record(self, content: str, writer: str) -> int:
        """正常写入：同一事务内取号、登记台账、落记录，全部提交。"""
        with self.conn() as c, c.cursor() as cur:
            cur.execute("SELECT nextval('reg_seq')")
            new_id = cur.fetchone()[0]
            cur.execute(
                "INSERT INTO seq_ledger(seq_value, kind, note) VALUES (%s,'committed',%s)",
                (new_id, f"record {new_id}"),
            )
            cur.execute(
                "INSERT INTO pub_records(id, content, written_by) VALUES (%s,%s,%s)",
                (new_id, content, writer),
            )
            c.commit()
            return new_id

    def rollback_take_number(self, note: str = "模拟取号后回滚") -> int:
        """模拟取号后回滚：
        第一笔事务取号并故意回滚（pub_records 不落任何记录）；
        第二笔独立事务把这个号以 rolled_back 记入台账并提交，
        使“曾经发出过的号”可随逻辑复制到达订阅库。
        """
        with self.conn() as c, c.cursor() as cur:
            cur.execute("SELECT nextval('reg_seq')")
            rolled_id = cur.fetchone()[0]
            cur.execute(
                "INSERT INTO pub_records(id, content, written_by) VALUES (%s,%s,%s)",
                (rolled_id, "本笔将回滚，不应出现在任何库", "rolled_back_tx"),
            )
            c.rollback()
        with self.conn() as c, c.cursor() as cur:
            cur.execute(
                "INSERT INTO seq_ledger(seq_value, kind, note) VALUES (%s,'rolled_back',%s)",
                (rolled_id, note),
            )
            c.commit()
        return rolled_id

    # ---------- 读数 ----------
    def list_records(self) -> list[dict]:
        with self.conn() as c, c.cursor(row_factory=dict_row) as cur:
            cur.execute(
                "SELECT id, content, written_by, created_at "
                "FROM pub_records ORDER BY id"
            )
            return cur.fetchall()

    def ledger(self) -> list[dict]:
        with self.conn() as c, c.cursor(row_factory=dict_row) as cur:
            cur.execute(
                "SELECT seq_value, kind, note, logged_at "
                "FROM seq_ledger ORDER BY id"
            )
            return cur.fetchall()

    def max_issued(self) -> int:
        """台账中记录过的最大号（含已回滚取号）。
        台账为空时用序列状态兜底：仅当 is_called=true 时 last_value 才算已发号。"""
        with self.conn() as c, c.cursor() as cur:
            cur.execute("SELECT COALESCE(max(seq_value), 0) FROM seq_ledger")
            m_ledger = cur.fetchone()[0]
            cur.execute(
                "SELECT CASE WHEN is_called THEN last_value ELSE 0 END FROM reg_seq"
            )
            m_seq = cur.fetchone()[0]
            return max(int(m_ledger), int(m_seq))

    def count_records(self) -> int:
        with self.conn() as c, c.cursor() as cur:
            cur.execute("SELECT count(*) FROM pub_records")
            return cur.fetchone()[0]

    # ---------- LSN / 复制追赶 ----------
    def primary_wal_lsn(self) -> str:
        with self.conn() as c, c.cursor() as cur:
            cur.execute("SELECT pg_current_wal_lsn()::text")
            return cur.fetchone()[0]

    def subscription_lsn(self) -> str | None:
        """订阅端已持久化回放的 LSN（pg_subscription_rel.srsublsn）。"""
        with self.conn() as c, c.cursor() as cur:
            cur.execute(
                "SELECT max(srsublsn)::text FROM pg_subscription_rel"
            )
            row = cur.fetchone()
            return row[0] if row and row[0] else None

    def replication_lag_rows(self) -> list[dict]:
        """主库视角的复制槽/发送端延迟。"""
        with self.conn() as c, c.cursor(row_factory=dict_row) as cur:
            cur.execute(
                """
                SELECT s.slot_name, s.plugin, s.slot_type, s.active,
                       s.confirmed_flush_lsn::text AS confirmed_flush_lsn,
                       pg_current_wal_lsn()::text  AS current_lsn,
                       pg_wal_lsn_diff(pg_current_wal_lsn(), s.confirmed_flush_lsn) AS lag_bytes
                FROM pg_replication_slots s
                WHERE s.slot_name = 'reg_slot'
                """
            )
            return cur.fetchall()

    # ---------- 切主动作 ----------
    def disable_subscription(self) -> None:
        with self.conn() as c:
            c.execute("ALTER SUBSCRIPTION reg_sub DISABLE")
            c.commit()

    def advance_sequence_to(self, value: int) -> int:
        """把本库序列抬到 value：setval(..., is_called=true) 后，
        下一次 nextval 必为 value+1，即严格大于所有已发出的号（含回滚号）。
        返回抬升后下一个 nextval 将得到的值。"""
        with self.conn() as c, c.cursor() as cur:
            cur.execute("SELECT setval('reg_seq', %s, true)", (value,))
            cur.execute("SELECT %s + 1", (value,))
            nxt = cur.fetchone()[0]
            c.commit()
            return nxt

    def sync_identity_sequences(self) -> None:
        """逻辑复制不同步 IDENTITY 底层序列：订阅库的 seq_ledger_id_seq、
        switchover_log_id_seq 不会随数据推进。转正前把它们 setval 到各自表
        当前最大 id，避免新主本地插入时主键冲突。空表则归位为“未使用”态。"""
        with self.conn() as c, c.cursor() as cur:
            cur.execute("SELECT count(*), COALESCE(max(id), 1) FROM seq_ledger")
            cnt, max_id = cur.fetchone()
            cur.execute(
                "SELECT setval(pg_get_serial_sequence('seq_ledger','id'), %s, %s)",
                (max_id, cnt > 0),
            )
            cur.execute("SELECT count(*), COALESCE(max(id), 1) FROM switchover_log")
            cnt, max_id = cur.fetchone()
            cur.execute(
                "SELECT setval(pg_get_serial_sequence('switchover_log','id'), %s, %s)",
                (max_id, cnt > 0),
            )
            c.commit()

    def append_switchover_log(self, row: dict) -> None:
        with self.conn() as c:
            c.execute(
                """
                INSERT INTO switchover_log
                  (round, result, deadline_ms, stopped_ms, max_issued, target_lsn, detail)
                VALUES (%(round)s, %(result)s, %(deadline_ms)s, %(stopped_ms)s,
                        %(max_issued)s, %(target_lsn)s, %(detail)s)
                """,
                row,
            )
            c.commit()

    def list_switchover_log(self) -> list[dict]:
        with self.conn() as c, c.cursor(row_factory=dict_row) as cur:
            cur.execute(
                "SELECT round, result, deadline_ms, stopped_ms, max_issued, "
                "target_lsn, detail, created_at FROM switchover_log ORDER BY id"
            )
            return cur.fetchall()

    def reset_business_data(self) -> None:
        with self.conn() as c:
            c.execute("TRUNCATE pub_records RESTART IDENTITY")
            c.execute("TRUNCATE seq_ledger RESTART IDENTITY")
            c.execute("TRUNCATE switchover_log RESTART IDENTITY")
            c.execute("ALTER SEQUENCE reg_seq RESTART WITH 1")
            c.commit()
