#!/usr/bin/env python3
"""切主并发流程端到端测试（通过演练页 HTTP 接口 + 故障注入钩子驱动）。

修复目标：请求“接单后、发号前”卡住时，切主不得误报成功；
在途要么发号前退回、要么切主成功前结清；成功后迟到请求写不进旧主、不重号。

故障注入由应用环境变量控制（默认关闭）：
  FAULT_STALL=write|rollback|both，FAULT_STALL_SEC=<秒>
本测试会自行拉起两个带不同注入配置的 Flask 实例（端口 8011/8012），
复用同一套 PostgreSQL，互不干扰地验证。

场景：
  1. 正常接管（无注入，回归基线）
  2. 登记卡在发号前：短时限 -> 超时恢复旧主，在途在旧主继续且成功
  3. 登记卡在发号前：长时限 -> 在途结清+追平后成功，迟到/新写不重号
  4. 回滚取号卡在发号前：长时限成功，新主首号越过回滚号
  5. 停写窗口新登记/取号在发号前被明确退回
  6. 切主成功后旧主写围栏拒绝迟到写入（DB 层直连验证）
"""
from __future__ import annotations

import os
import signal
import socket
import subprocess
import sys
import time

import psycopg
import requests

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PY = os.environ.get("TEST_PY", sys.executable)
P_DSN = os.environ.get("PRIMARY_DSN", "host=127.0.0.1 port=5544 dbname=registry user=drill")
S_DSN = os.environ.get("SUB_DSN", "host=127.0.0.1 port=5545 dbname=registry user=drill")

PASS = FAIL = 0


def check(name, cond, extra=""):
    global PASS, FAIL
    if cond:
        PASS += 1
    else:
        FAIL += 1
    print(f"[{'PASS' if cond else 'FAIL'}] {name}" + (f" —— {extra}" if extra else ""))


def wait_port(port, timeout=15):
    end = time.time() + timeout
    while time.time() < end:
        try:
            with socket.create_connection(("127.0.0.1", port), 1):
                return True
        except OSError:
            time.sleep(0.2)
    return False


class AppInstance:
    def __init__(self, port, stall_kind, stall_sec):
        self.port = port
        env = dict(os.environ)
        env.update({
            "PRIMARY_DSN": P_DSN, "SUB_DSN": S_DSN,
            "FLASK_PORT": str(port),
            "FAULT_STALL": stall_kind,
            "FAULT_STALL_SEC": str(stall_sec),
        })
        self.proc = subprocess.Popen(
            [PY, "-m", "flask", "--app", "app.main", "run",
             "--host", "127.0.0.1", "--port", str(port), "--no-reload"],
            cwd=REPO, env=env,
            stdout=open(f"/tmp/drill_app_{port}.log", "ab"),
            stderr=subprocess.STDOUT, start_new_session=True,
        )

    @property
    def base(self):
        return f"http://127.0.0.1:{self.port}"

    def stop(self):
        try:
            os.killpg(os.getpgid(self.proc.pid), signal.SIGTERM)
            self.proc.wait(timeout=8)
        except Exception:
            self.proc.kill()

    def post(self, path, **data):
        r = requests.post(self.base + path, data=data, timeout=20, allow_redirects=False)
        r.raise_for_status()
        return r

    def status(self):
        return requests.get(self.base + "/status.json", timeout=10).json()

    def wait_phase(self, phases, timeout=20):
        end = time.time() + timeout
        while time.time() < end:
            st = self.status()
            if st["snap"]["phase"] in phases:
                return st
            time.sleep(0.05)
        raise AssertionError(f"phase={self.status()['snap']['phase']}")


def wait_caught(app, timeout=10):
    end = time.time() + timeout
    while time.time() < end:
        st = app.status()
        if (st["primary"]["count"] == st["sub"]["count"]
                and st["primary"]["max_issued"] == st["sub"]["max_issued"]):
            return st
        time.sleep(0.1)
    return app.status()


def ids(rows):
    return [r["id"] for r in rows]


def reset(app):
    app.post("/reset")
    time.sleep(1.0)


# ---------------------------------------------------------------- 1 正常接管
def scenario_normal(app):
    print("\n=== 场景 1：正常接管回归（无注入）===")
    reset(app)
    app.post("/write", content="记录 A")
    app.post("/write", content="记录 B")
    st = wait_caught(app)
    check("两库记录一致 [1,2]", ids(st["sub"]["records"]) == [1, 2])
    app.post("/switchover/start", deadline_ms=5000)
    st = app.wait_phase(("success", "timeout"))
    check("正常切主成功", st["snap"]["phase"] == "success", st["snap"]["phase"])
    check("成功时在途为 0", st["snap"]["inflight_count"] == 0)
    app.post("/write", content="新主 C")
    st = app.status()
    check("新主新号 3 不重号", ids(st["sub"]["records"]) == [1, 2, 3])


# ------------------------------------------------ 2 登记卡住 + 短时限超时
def scenario_stuck_write_timeout(app):
    print("\n=== 场景 2：登记卡在发号前，短时限 -> 超时，旧主继续 ===")
    reset(app)
    app.post("/write", content="基线 1")
    time.sleep(0.5)

    # 故障注入：该请求接单后挂起 3 秒（FAULT_STALL_SEC），期间处于 inflight
    t0 = time.time()
    # 用后台线程发请求（请求会阻塞约 3 秒），主线程同时发起切主并观察在途
    import threading
    fire = threading.Thread(target=app.post, kwargs={"path": "/write", "content": "卡住的登记"})
    fire.start()
    time.sleep(0.4)  # 等请求接单并进入挂起
    st = app.status()
    check("卡住期间可见 1 笔在途登记", st["snap"]["inflight_count"] == 1,
          str(st["snap"].get("inflight")))

    # 在挂起期间发起 2 秒短时限切主：在途等不完，必然超时
    app.post("/switchover/start", deadline_ms=2000)
    time.sleep(0.3)
    st = app.status()
    check("在途登记未结清时切主不得报成功（仍 waiting）",
          st["snap"]["phase"] == "waiting", st["snap"]["phase"])

    st = app.wait_phase(("timeout", "success"), timeout=12)
    fire.join(timeout=10)
    elapsed = time.time() - t0
    snap = st["snap"]
    check("短时限内切主超时（等待在途计入时限）",
          snap["phase"] == "timeout", snap["phase"])
    check("超时落定记录了停写时长", snap["stopped_ms"] is not None,
          f"stopped_ms={snap['stopped_ms']}")
    check("超时后恢复旧主接单", snap["writer"] == "old_primary")
    # 挂起请求恢复后在旧主继续并成功（号 2，无报错、无丢失）
    st = app.status()
    p_ids = ids(st["primary"]["records"])
    check("未结清请求恢复后在旧主继续并落账", 2 in p_ids, f"p_ids={p_ids}")
    check("请求总耗时覆盖了挂起时长", elapsed >= 2.5, f"{elapsed:.1f}s")


# ------------------------------------------------ 3 登记卡住 + 长时限成功
def scenario_stuck_write_success(app):
    print("\n=== 场景 3：登记卡在发号前，长时限 -> 结清后成功，无重号 ===")
    reset(app)
    app.post("/write", content="基线 1")
    time.sleep(0.5)

    # 挂起的登记（3 秒）与切主并发：切主给 8 秒，在途先结清、复制再追平，然后成功
    import threading
    fire = threading.Thread(target=app.post,
                            kwargs={"path": "/write", "content": "卡住后结清的登记"})
    fire.start()
    time.sleep(0.4)
    st = app.status()
    check("切主发起前在途在册", st["snap"]["inflight_count"] == 1)
    app.post("/switchover/start", deadline_ms=8000)
    st = app.wait_phase(("success", "timeout"), timeout=12)
    fire.join(timeout=10)
    snap = st["snap"]
    check("在途结清且追平后切主成功", snap["phase"] == "success", snap["phase"])
    check("成功时在途清零", snap["inflight_count"] == 0)
    st = app.status()
    p_ids = ids(st["primary"]["records"])
    s_ids = ids(st["sub"]["records"])
    check("结清的发布记录在订阅库查得到", set(p_ids) <= set(s_ids),
          f"p={p_ids} s={s_ids}")
    check("取号台账也在订阅库查得到",
          st["primary"]["max_issued"] == st["sub"]["max_issued"]
          and len(st["sub"]["ledger"]) == len(st["primary"]["ledger"]))
    # 切主后新主发号，必须越过旧主全部号
    app.post("/write", content="新主记录")
    st = app.status()
    new_ids = ids(st["sub"]["records"])
    check("新主发号越过旧主全部号且无重号",
          new_ids == [1, 2, 3] and len(set(new_ids)) == 3, f"ids={new_ids}")


# ------------------------------------------------ 4 回滚取号卡住后成功
def scenario_stuck_rollback(app):
    print("\n=== 场景 4：回滚取号卡在发号前，结清后成功且新主越过回滚号 ===")
    reset(app)
    app.post("/write", content="基线 1")
    time.sleep(0.5)

    import threading
    fire = threading.Thread(target=app.post, kwargs={"path": "/rollback_take"})
    fire.start()  # 注入挂起 3 秒
    time.sleep(0.4)
    st = app.status()
    check("回滚取号在途在册", st["snap"]["inflight_count"] == 1,
          str(st["snap"].get("inflight")))
    app.post("/switchover/start", deadline_ms=8000)
    st = app.wait_phase(("success", "timeout"), timeout=12)
    fire.join(timeout=10)
    snap = st["snap"]
    check("回滚在途结清后切主成功", snap["phase"] == "success", snap["phase"])
    check("最大已发号包含回滚号(2)", snap["max_issued"] == 2,
          f"max={snap['max_issued']}")
    check("新主承诺首号越过回滚号(=3)", snap["next_id_promised"] == 3,
          f"next={snap['next_id_promised']}")
    # 回滚台账必须在订阅库查得到
    st = app.status()
    check("回滚台账已复制到订阅库",
          any(l["kind"] == "rolled_back" and l["seq_value"] == 2
              for l in st["sub"]["ledger"]))
    app.post("/write", content="新主记录")
    st = app.status()
    check("新主实际首号为 3，不撞回滚号",
          ids(st["sub"]["records"]) == [1, 3], ids(st["sub"]["records"]))


# ------------------------------------------------ 5 停写窗口发号前退回
def scenario_reject_during_waiting(app):
    print("\n=== 场景 5：停写窗口新登记/取号在发号前明确退回 ===")
    reset(app)
    app.post("/write", content="基线 1")
    time.sleep(0.5)
    # 暂停订阅制造持续 waiting
    app.post("/subscription/pause")
    app.post("/switchover/start", deadline_ms=4000)
    time.sleep(0.4)
    st = app.status()
    check("处于 waiting 停写窗口", st["snap"]["phase"] == "waiting")

    # 跟随重定向取 flash 正文（被拒请求 302 回首页，flash 随响应渲染）
    page_w = requests.post(app.base + "/write", data={"content": "停写期登记"},
                           timeout=10, allow_redirects=True).text
    page_r = requests.post(app.base + "/rollback_take", data={},
                           timeout=10, allow_redirects=True).text
    check("停写窗口登记被退回（页面提示发号前退回）", "发号前退回" in page_w)
    check("停写窗口取号被退回", "停写窗口拒绝取号" in page_r)
    st = app.status()
    check("被拒请求不进入在途、不消耗号",
          st["snap"]["inflight_count"] == 0 and st["primary"]["max_issued"] == 1,
          f"inflight={st['snap']['inflight_count']} max={st['primary']['max_issued']}")
    # 等超时落定，恢复订阅收尾，避免污染后续
    app.wait_phase(("timeout",), timeout=8)
    app.post("/subscription/resume")


# ------------------------------------------------ 6 旧主写围栏
def scenario_fence_blocks_late_write(app):
    print("\n=== 场景 6：切主成功后旧主围栏拒绝迟到写入（DB 直连兜底验证）===")
    reset(app)
    app.post("/write", content="基线 1")
    time.sleep(0.5)
    app.post("/switchover/start", deadline_ms=5000)
    st = app.wait_phase(("success", "timeout"))
    check("切主成功", st["snap"]["phase"] == "success", st["snap"]["phase"])

    with psycopg.connect(P_DSN) as c, c.cursor() as cur:
        cur.execute("SELECT fenced FROM write_fence WHERE id=1")
        armed = cur.fetchone()[0]
        check("旧主围栏已武装", armed is True)
        cur.execute("SELECT last_value, is_called FROM reg_seq")
        seq_before = cur.fetchone()
        blocked_rec = blocked_led = False
        try:
            cur.execute("INSERT INTO pub_records(id, content) VALUES (999, '迟到')")
            c.commit()
        except psycopg.Error as exc:
            blocked_rec = "write fence" in str(exc)
            c.rollback()
        try:
            cur.execute(
                "INSERT INTO seq_ledger(seq_value, kind, note) VALUES (998,'rolled_back','x')"
            )
            c.commit()
        except psycopg.Error as exc:
            blocked_led = "write fence" in str(exc)
            c.rollback()
        cur.execute("SELECT last_value, is_called FROM reg_seq")
        seq_after = cur.fetchone()
    check("围栏拒绝迟到 pub_records 写入", blocked_rec)
    check("围栏拒绝迟到 seq_ledger 写入", blocked_led)
    check("围栏拦截不改变旧主序列状态", seq_before == seq_after,
          f"{seq_before} -> {seq_after}")


def main():
    # 两个实例：A 无注入跑正常/围栏场景；B 注入 write 挂起；C 注入 rollback 挂起
    app_a = AppInstance(8011, stall_kind="", stall_sec=0)
    app_b = AppInstance(8012, stall_kind="write", stall_sec=3)
    app_c = AppInstance(8013, stall_kind="rollback", stall_sec=3)
    try:
        for a in (app_a, app_b, app_c):
            if not wait_port(a.port):
                print(f"实例 {a.port} 启动失败，见 /tmp/drill_app_{a.port}.log")
                return 2
        scenario_normal(app_a)
        scenario_reject_during_waiting(app_a)
        scenario_fence_blocks_late_write(app_a)
        scenario_stuck_write_timeout(app_b)
        scenario_stuck_write_success(app_b)
        scenario_stuck_rollback(app_c)
    finally:
        for a in (app_a, app_b, app_c):
            a.stop()
    print(f"\n================ 并发测试汇总 ================")
    print(f"通过 {PASS} 项，失败 {FAIL} 项")
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
