"""切主状态机（含在途请求登记与旧主写围栏）。

状态流转：
  idle（写旧主） --发起(deadline)--> waiting（停写：立即拒绝新登记/取号，
                                        已接单的在途请求登记在册）
  waiting --时限内全部在途结清且订阅追平--> success（武装旧主围栏、禁用订阅、
                                        抬序列，此后只写新主）
  waiting --超时--> timeout（解除停写、恢复旧主接单，未结清请求可在旧主继续；
                              本轮结果永久锁定，后来追平也不翻案）

并发正确性三道闸：
  1. 应用层在途登记：登记/取号请求在“接单”时即登记 inflight，结清（提交/回滚/
     退回）后注销；waiting 期间新请求在发号前就被明确拒绝。
  2. 切主等待：success 之前必须 inflight 清零（在途全部结清），等待时间计入
     deadline，到期未清零则 timeout。
  3. 旧主写围栏（DB 触发器）：success 落定瞬间武装，兜住“接单后挂起、切主
     成功后才补写”的迟到请求——即使应用层闸门被绕过，旧主也落不了笔。
"""
from __future__ import annotations

import threading
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone


OLD_PRIMARY = "old_primary"
NEW_PRIMARY = "new_primary"


def now_ms() -> int:
    return int(time.monotonic() * 1000)


def ts() -> str:
    return datetime.now(timezone.utc).astimezone().strftime("%Y-%m-%d %H:%M:%S")


@dataclass
class InflightRequest:
    """一笔已接单、尚未结清的登记/取号请求。"""
    req_id: int
    kind: str           # write / rollback_take
    started_at: float   # time.monotonic()
    detail: str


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


class RejectedDuringStopWrite(Exception):
    """停写窗口内的新请求：发号前明确退回。"""


class SwitchoverManager:
    def __init__(self, primary, sub):
        self.p = primary
        self.s = sub
        self.state = SwitchoverState()
        self._lock = threading.RLock()
        self._thread: threading.Thread | None = None
        # 在途请求表：req_id -> InflightRequest
        self._inflight: dict[int, InflightRequest] = {}
        self._next_req_id = 0
        # 每轮切主开始时记下在途快照的条件变量，供后台线程等待结清
        self._cond = threading.Condition(self._lock)

    # ---------- 在途请求登记 ----------
    def begin_request(self, kind: str, detail: str = "") -> int:
        """请求接单入口。停写窗口（waiting）内一律在发号前明确拒绝。
        返回在途 req_id；调用方结清后必须调用 end_request。"""
        with self._lock:
            if self.state.phase == "waiting":
                raise RejectedDuringStopWrite(
                    f"切主停写窗口（第 {self.state.round_no} 轮 waiting）："
                    "新登记/取号在发号前退回，请等切主落定后重试"
                )
            self._next_req_id += 1
            req_id = self._next_req_id
            self._inflight[req_id] = InflightRequest(
                req_id=req_id, kind=kind, started_at=time.monotonic(), detail=detail
            )
            return req_id

    def end_request(self, req_id: int) -> None:
        """请求结清（提交/回滚/失败退回都算）：注销在途并唤醒等待者。"""
        with self._lock:
            self._inflight.pop(req_id, None)
            self._cond.notify_all()

    def inflight_snapshot(self) -> list[dict]:
        with self._lock:
            return [
                {"req_id": r.req_id, "kind": r.kind,
                 "age_ms": int((time.monotonic() - r.started_at) * 1000),
                 "detail": r.detail}
                for r in self._inflight.values()
            ]

    def _inflight_count(self) -> int:
        return len(self._inflight)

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
                "inflight_count": len(self._inflight),
                "inflight": self.inflight_snapshot(),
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
            waiting = self._inflight_count()
            st.detail = (
                f"第 {round_no} 轮切主发起：停止接单，等待订阅库在 {deadline_ms}ms 内追平；"
                f"发起时仍有 {waiting} 笔在途请求须先结清（等待计入时限）"
            )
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
        inflight_seen = -1
        while True:
            # 条件 1：所有已接单请求必须结清（inflight 清零）。等待在途的时间
            # 与等复制追平共用同一个 deadline——到期未结清即超时，不额外加时。
            with self._lock:
                inflight_now = self._inflight_count()
            if inflight_now != inflight_seen:
                inflight_seen = inflight_now

            # 条件 2：追平判定以数据级一致性为准（权威标准）：
            #   两库记录数、记录 id 集合、最大已发号（含回滚）全部一致。
            # LSN 仅作辅助展示：srsublsn 只标记最后一笔已回放事务，
            # 而 pg_current_wal_lsn 还包含业务事务之后的系统 WAL，二者不保证相等，
            # 因此不能把 “sub_lsn >= current_lsn” 作为必要条件。
            data_caught = False
            try:
                last_sub_lsn = self.s.subscription_lsn()
                data_caught = (
                    inflight_now == 0
                    and self.p.count_records() == self.s.count_records()
                    and self.p.max_issued() == self.s.max_issued()
                    and self._record_id_sets_equal()
                    and self._ledger_sets_equal()
                )
            except Exception as exc:  # 订阅被暂停/查询失败等情况
                with self._lock:
                    self.state.last_error = f"追平核对异常: {exc}"

            if data_caught:
                caught = True
                break

            if now_ms() >= deadline:
                break
            # 在途未结清时用条件变量短等，结清即被唤醒；否则 50ms 轮询复制
            with self._cond:
                if inflight_now > 0:
                    self._cond.wait(timeout=0.05)
                else:
                    time.sleep(0.05)

        elapsed = now_ms() - begin
        with self._lock:
            st = self.state
            if st.round_no != round_no or st.phase != "waiting":
                return  # 已被 reset，结果作废
            st.stopped_ms = elapsed
            st.sub_lsn_at_end = last_sub_lsn

            if caught:
                # 进入收尾前再确认一次在途已清零（无新请求能在 waiting 进入）
                if self._inflight_count() != 0:
                    self._finish_timeout(
                        round_no, deadline_ms, elapsed, target_lsn, last_sub_lsn
                    )
                else:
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
            # 武装旧主写围栏：此后迟到请求即便绕过应用层闸门也写不进旧主
            self.p.arm_write_fence(round_no)
            st.phase = "success"
            st.ended_at = ts()
            st.max_issued = max_issued
            st.next_id_promised = next_id
            st.detail = (
                f"第 {round_no} 轮切主成功：在途请求已全部结清，旧主写围栏已武装，"
                f"订阅已禁用，新主序列抬至 {max_issued}，"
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
        left = self._inflight_count()
        st.detail = (
            f"第 {round_no} 轮切主超时（时限 {deadline_ms}ms，实际等待 {elapsed}ms，"
            f"停写点 {target_lsn}，订阅端 {sub_lsn}，到期未结清在途 {left} 笔）："
            "恢复旧主接单，未结清请求可在旧主继续；即使订阅后来追平，本轮切主也不再生效"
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

    def _ledger_sets_equal(self) -> bool:
        """两库 seq_ledger 取号台账的 (seq_value, kind) 集合必须完全一致——
        报成功前，每一笔已发号（含 rolled_back）的台账都要在订阅库查得到。"""
        def rows(db):
            with db.conn() as c, c.cursor() as cur:
                cur.execute(
                    "SELECT array_agg((seq_value, kind) ORDER BY (seq_value, kind)) "
                    "FROM seq_ledger"
                )
                return cur.fetchone()[0] or []
        return rows(self.p) == rows(self.s)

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
            self._inflight.clear()
            self.state = SwitchoverState()

    def current_writer_db(self):
        return self.s if self.state.phase == "success" else self.p
