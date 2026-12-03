"""切主状态机。

状态流转：
  idle（写旧主） --发起(deadline)--> waiting（停写，等订阅追平）
  waiting --时限内追平--> success（禁用订阅、抬序列、写新主，永久锁定本轮结果）
  waiting --超时--> timeout（恢复写旧主，永久锁定本轮结果；
                              即使后来订阅追平，这轮也不再生效）

停写时长 = waiting 进入到终态落定之间的毫秒数，即网页上展示的“停写时长”。
"""
from __future__ import annotations

import threading
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone

import psycopg

OLD_PRIMARY = "old_primary"
NEW_PRIMARY = "new_primary"


def now_ms() -> int:
    return int(time.monotonic() * 1000)


def ts() -> str:
    return datetime.now(timezone.utc).astimezone().strftime("%Y-%m-%d %H:%M:%S")


@dataclass
class SwitchoverState:
    phase: str = "idle"  # idle / waiting / success / timeout
    round_no: int = 0
    deadline_ms: int = 0
    started_at: str = ""
    ended_at: str = ""
    stopped_ms: int | None = None
    target_lsn: str | None = None
    sub_lsn_at_end: str | None = None
    max_issued: int | None = None
    next_id_promised: int | None = None
    detail: str = ""
    history: list[dict] = field(default_factory=list)
    last_error: str = ""

    @property
    def writer(self) -> str:
        return NEW_PRIMARY if self.phase == "success" else OLD_PRIMARY

    @property
    def accepting_writes(self) -> bool:
        # waiting 阶段两库都不接写：这是演练中的“停写窗口”
        return self.phase != "waiting"


class SwitchoverManager:
    def __init__(self, primary, sub):
        self.p = primary
        self.s = sub
        self.state = SwitchoverState()
        self._lock = threading.RLock()
        self._thread: threading.Thread | None = None

    # ---------- 查询 ----------
    def snapshot(self) -> dict:
        with self._lock:
            st = self.state
            return {
                "phase": st.phase,
                "round": st.round_no,
                "deadline_ms": st.deadline_ms,
                "started_at": st.started_at,
                "ended_at": st.ended_at,
                "stopped_ms": st.stopped_ms,
                "target_lsn": st.target_lsn,
                "sub_lsn_at_end": st.sub_lsn_at_end,
                "max_issued": st.max_issued,
                "next_id_promised": st.next_id_promised,
                "detail": st.detail,
                "writer": st.writer,
                "accepting_writes": st.accepting_writes,
                "history": list(st.history),
                "last_error": st.last_error,
            }

    def ensure_idle_for_new_round(self) -> str | None:
        with self._lock:
            if self.state.phase == "waiting":
                return "上一轮切主仍在进行（停写等待中），请等待其结束"
            return None

    # ---------- 发起切主 ----------
    def start(self, deadline_ms: int) -> dict:
        deadline_ms = max(50, int(deadline_ms))
        with self._lock:
            err = self.ensure_idle_for_new_round()
            if err:
                return {"ok": False, "error": err}
            st = self.state
            st.round_no += 1
            round_no = st.round_no
            st.phase = "waiting"
            st.deadline_ms = deadline_ms
            st.started_at = ts()
            st.ended_at = ""
            st.stopped_ms = None
            st.target_lsn = None
            st.sub_lsn_at_end = None
            st.max_issued = None
            st.next_id_promised = None
            st.detail = f"第 {round_no} 轮切主发起：停止向旧主写入，等待订阅库在 {deadline_ms}ms 内追平"
            st.last_error = ""

        self._thread = threading.Thread(
            target=self._run, args=(round_no, deadline_ms), daemon=True
        )
        self._thread.start()
        return {"ok": True, "round": round_no}

    # ---------- 后台轮询 ----------
    def _run(self, round_no: int, deadline_ms: int) -> None:
        try:
            self._run_loop(round_no, deadline_ms)
        except Exception as exc:  # 兜底：任何未预期异常都不能让状态永久卡在 waiting
            import traceback
            traceback.print_exc()
            with self._lock:
                st = self.state
                if st.round_no == round_no and st.phase == "waiting":
                    st.phase = "timeout"
                    st.ended_at = ts()
                    st.stopped_ms = self.state.deadline_ms
                    st.detail = f"第 {round_no} 轮切主异常终止，按超时处理继续写旧主: {exc}"
                    st.last_error = repr(exc)

    def _run_loop(self, round_no: int, deadline_ms: int) -> None:
        begin = now_ms()
        target_lsn = self.p.primary_wal_lsn()
        with self._lock:
            self.state.target_lsn = target_lsn

        deadline = begin + deadline_ms
        caught = False
        last_sub_lsn = None
        while True:
            # 追平判定以数据级一致性为准（权威标准）：
            #   两库记录数、记录 id 集合、最大已发号（含回滚）全部一致。
            # LSN 仅作辅助展示：srsublsn 只标记最后一笔已回放事务，
            # 而 pg_current_wal_lsn 还包含业务事务之后的系统 WAL，二者不保证相等，
            # 因此不能把 “sub_lsn >= current_lsn” 作为必要条件。
            try:
                last_sub_lsn = self.s.subscription_lsn()
                if (
                    self.p.count_records() == self.s.count_records()
                    and self.p.max_issued() == self.s.max_issued()
                    and self._record_id_sets_equal()
                ):
                    caught = True
                    break
            except Exception as exc:  # 订阅被暂停/查询失败等情况
                with self._lock:
                    self.state.last_error = f"追平核对异常: {exc}"

            if now_ms() >= deadline:
                break
            time.sleep(0.05)

        elapsed = now_ms() - begin
        with self._lock:
            st = self.state
            if st.round_no != round_no or st.phase != "waiting":
                return  # 已被 reset，结果作废
            st.stopped_ms = elapsed
            st.sub_lsn_at_end = last_sub_lsn

            if caught:
                self._finish_success(round_no, deadline_ms, elapsed, target_lsn)
            else:
                self._finish_timeout(round_no, deadline_ms, elapsed, target_lsn, last_sub_lsn)

    def _finish_success(self, round_no, deadline_ms, elapsed, target_lsn) -> None:
        st = self.state
        try:
            # 旧主已提交记录全部在订阅库可查（循环中已做 count + id 集合 + 台账号核对）
            max_issued = self.s.max_issued()
            # 先同步 IDENTITY 底层序列（逻辑复制不推进订阅库本地序列）
            self.s.sync_identity_sequences()
            # 断开订阅，订阅库转正
            self.s.disable_subscription()
            # 抬升本库序列：新编号严格大于旧主发过的所有号（含回滚号）
            next_id = self.s.advance_sequence_to(max_issued)
            st.phase = "success"
            st.ended_at = ts()
            st.max_issued = max_issued
            st.next_id_promised = next_id
            st.detail = (
                f"第 {round_no} 轮切主成功：订阅已禁用，新主序列抬至 {max_issued}，"
                f"此后新编号从 {next_id} 开始（> 旧主全部已发号，含回滚号）"
            )
            self.s.append_switchover_log({
                "round": round_no, "result": "success", "deadline_ms": deadline_ms,
                "stopped_ms": elapsed, "max_issued": max_issued,
                "target_lsn": target_lsn, "detail": st.detail,
            })
            st.history.append(self._history_row(st, "success"))
        except Exception as exc:
            st.phase = "timeout"
            st.ended_at = ts()
            st.detail = f"切主收尾失败，保持写旧主: {exc}"
            st.last_error = str(exc)
            try:
                self.p.append_switchover_log({
                    "round": round_no, "result": "timeout", "deadline_ms": deadline_ms,
                    "stopped_ms": elapsed, "max_issued": None,
                    "target_lsn": target_lsn, "detail": st.detail,
                })
            except Exception:
                pass
            st.history.append(self._history_row(st, "timeout"))

    def _finish_timeout(self, round_no, deadline_ms, elapsed, target_lsn, sub_lsn) -> None:
        st = self.state
        st.phase = "timeout"
        st.ended_at = ts()
        st.detail = (
            f"第 {round_no} 轮切主超时（时限 {deadline_ms}ms，实际等待 {elapsed}ms，"
            f"停写点 {target_lsn}，订阅端 {sub_lsn}）：继续写旧主；"
            "即使订阅后来追平，本轮切主也不再生效"
        )
        self.p.append_switchover_log({
            "round": round_no, "result": "timeout", "deadline_ms": deadline_ms,
            "stopped_ms": elapsed, "max_issued": None,
            "target_lsn": target_lsn, "detail": st.detail,
        })
        st.history.append(self._history_row(st, "timeout"))

    def _history_row(self, st, result) -> dict:
        return {
            "round": st.round_no, "result": result,
            "deadline_ms": st.deadline_ms, "stopped_ms": st.stopped_ms,
            "target_lsn": st.target_lsn, "sub_lsn_at_end": st.sub_lsn_at_end,
            "max_issued": st.max_issued, "ended_at": st.ended_at, "detail": st.detail,
        }

    # ---------- 工具 ----------
    def _record_id_sets_equal(self) -> bool:
        """两库 pub_records 的 id 集合必须完全一致（旧主已提交记录全部可在订阅库查到）。"""
        with self.p.conn() as c, c.cursor() as cur:
            cur.execute("SELECT array_agg(id ORDER BY id) FROM pub_records")
            p_ids = cur.fetchone()[0] or []
        with self.s.conn() as c, c.cursor() as cur:
            cur.execute("SELECT array_agg(id ORDER BY id) FROM pub_records")
            s_ids = cur.fetchone()[0] or []
        return p_ids == s_ids

    def reset(self) -> None:
        """演练重置：清两库业务数据、重建订阅、状态机归零。"""
        with self._lock:
            # 等待进行中的轮次停止（reset 后其收尾会因 round 不匹配自行退出）
            phase = self.state.phase
        if phase == "waiting":
            time.sleep(0.3)
        with self._lock:
            self.p.reset_business_data()
            self.s.reset_business_data()
            # 订阅可能已被禁用或处于异常态：重建为启用（DDL 需 autocommit）
            with self.s.autocommit_conn() as c:
                c.execute("DROP SUBSCRIPTION IF EXISTS reg_sub")
            with self.p.conn() as c:
                c.execute(
                    "SELECT pg_create_logical_replication_slot('reg_slot','pgoutput') "
                    "WHERE NOT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name='reg_slot')"
                )
                c.execute("DROP PUBLICATION IF EXISTS reg_pub")
                c.execute("CREATE PUBLICATION reg_pub FOR TABLE pub_records, seq_ledger")
                c.commit()
            self.s.ensure_subscription(self.p.dsn)
            self.state = SwitchoverState()

    def current_writer_db(self):
        return self.s if self.state.phase == "success" else self.p
