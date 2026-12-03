#!/usr/bin/env python3
"""端到端演练测试（通过演练页 HTTP 接口驱动）。

三个场景：
  1. 正常接管：写入 -> 限时切主成功 -> 旧主已提交记录全部在订阅库可查 ->
     只写新主 -> 新编号大于旧主全部编号（含回滚号）
  2. 回滚取号：模拟取号后回滚，pub_records 无此 id，台账有 rolled_back 留痕，
     切主后新主首号严格越过该回滚号
  3. 追平超时：暂停订阅 -> 极短时限切主 -> 超时后继续写旧主 ->
     恢复订阅追平 -> 这轮切主不翻案（phase 仍为 timeout，写入仍去旧主）
"""
from __future__ import annotations

import sys
import time

import requests

BASE = "http://127.0.0.1:8000"
PASS, FAIL = 0, 0
DETAIL = []


def check(name: str, cond: bool, extra: str = "") -> None:
    global PASS, FAIL
    tag = "PASS" if cond else "FAIL"
    if cond:
        PASS += 1
    else:
        FAIL += 1
    line = f"[{tag}] {name}" + (f" —— {extra}" if extra else "")
    DETAIL.append(line)
    print(line)


def post(path: str, **data) -> dict:
    r = requests.post(BASE + path, data=data, timeout=15, allow_redirects=False)
    r.raise_for_status()
    return r.json() if r.headers.get("Content-Type", "").startswith("application/json") else {}


def status() -> dict:
    return requests.get(BASE + "/status.json", timeout=10).json()


def wait_phase(phases, timeout=15):
    deadline = time.time() + timeout
    while time.time() < deadline:
        st = status()
        if st["snap"]["phase"] in phases:
            return st
        time.sleep(0.1)
    raise AssertionError(f"等待阶段 {phases} 超时，当前: {status()['snap']['phase']}")


def wait_replica_caught_up(timeout=10):
    """等订阅库记录数追平旧主。"""
    deadline = time.time() + timeout
    while time.time() < deadline:
        st = status()
        if st["primary"]["count"] == st["sub"]["count"] and \
           st["primary"]["max_issued"] == st["sub"]["max_issued"]:
            return st
        time.sleep(0.1)
    return status()


def ids(rows):
    return [r["id"] for r in rows]


def seq_values(rows):
    return [r["seq_value"] for r in rows]


# ---------------------------------------------------------------- 场景一+二
def scenario_normal_and_rollback():
    print("\n=== 场景 1+2：正常接管 + 回滚取号 ===")
    post("/reset")
    time.sleep(1.0)  # 等订阅重建后的初始同步
    st = status()
    check("重置后两库均无记录", st["primary"]["count"] == 0 and st["sub"]["count"] == 0)
    check("初始写入去向为旧主", st["snap"]["writer"] == "old_primary")

    # 两条正常记录
    post("/write", content="发布记录 A")
    post("/write", content="发布记录 B")
    # 一次回滚取号（预期号 3 被消耗但不落 pub_records）
    rb = post("/rollback_take")
    st = wait_replica_caught_up()
    check("旧主有 2 条已提交记录", st["primary"]["count"] == 2,
          f"count={st['primary']['count']}")
    check("订阅库同步到同样 2 条记录", st["sub"]["count"] == 2)
    check("两库记录 id 集合一致",
          ids(st["primary"]["records"]) == ids(st["sub"]["records"]) == [1, 2])
    check("回滚号未进入 pub_records",
          3 not in ids(st["primary"]["records"]) and 3 not in ids(st["sub"]["records"]))
    check("旧主台账留有 rolled_back 号 3",
          3 in seq_values(st["primary"]["ledger"]))
    check("回滚台账随复制到达订阅库",
          3 in seq_values(st["sub"]["ledger"]))
    check("旧主最大已发号为 3（含回滚）", st["primary"]["max_issued"] == 3,
          f"max={st['primary']['max_issued']}")

    # 发起时限 5s 的切主（同步延迟远小于此）
    post("/switchover/start", deadline_ms=5000)
    st = wait_phase(("success", "timeout"))
    snap = st["snap"]
    check("切主在时限内成功", snap["phase"] == "success", f"phase={snap['phase']}")
    check("页面记录了停写时长", snap["stopped_ms"] is not None and snap["stopped_ms"] >= 0,
          f"stopped_ms={snap['stopped_ms']}")
    check("切主时确认旧主最大已发号=3", snap["max_issued"] == 3)
    check("新主承诺首号=4（越过回滚号 3）", snap["next_id_promised"] == 4)

    # 旧主已提交记录须全部能在订阅库查到
    check("切主后订阅库可查旧主全部已提交记录",
          ids(st["sub"]["records"]) == [1, 2] and st["sub"]["count"] == 2)
    check("订阅已被禁用（转正）", st["sub_enabled"] is False)

    # 停写窗口写入应被拒绝
    # （success 已落定，改为验证 waiting 拒绝写入，见场景三）

    # 此后只写新主
    post("/write", content="切主后新主记录 C")
    st = status()
    check("切主后写入去向为新主", st["snap"]["writer"] == "new_primary")
    new_ids = ids(st["sub"]["records"])
    check("新记录只落在订阅库（新主）", 4 in new_ids and st["primary"]["count"] == 2,
          f"sub_ids={new_ids}, primary_count={st['primary']['count']}")
    check("新编号 4 严格大于旧主所有编号(含回滚号3)", max(new_ids) == 4)
    post("/write", content="切主后新主记录 D")
    st = status()
    check("新主编号单调递增(5)", ids(st["sub"]["records"]) == [1, 2, 4, 5])

    # 再回滚取号一次：新主回滚号也必须被越过（下一轮切主语义）
    before = status()
    before_max = before["sub"]["max_issued"]
    before_count = before["sub"]["count"]
    post("/rollback_take")
    # 回滚动作含两个独立事务（取号事务回滚 + 台账事务提交），
    # 这里轮询等待台账事务落定，避免读到两事务之间的瞬时窗口。
    st = None
    rolled = before_max
    for _ in range(50):
        st = status()
        if any(l["kind"] == "rolled_back" and l["seq_value"] > before_max
               for l in st["sub"]["ledger"]):
            break
        time.sleep(0.05)
    rolled = st["sub"]["max_issued"]
    # 回滚取号严格消耗一个新号；回滚事务的占位行（written_by=rolled_back_tx）
    # 随事务回滚而不存在，且记录条数不增加
    rollback_rows = [r for r in st["sub"]["records"]
                     if r["written_by"] == "rolled_back_tx"]
    check("新主回滚取号消耗下一个编号、记录数不增、回滚行不落库",
          rolled == before_max + 1
          and st["sub"]["count"] == before_count
          and not rollback_rows,
          f"before_max={before_max} rolled={rolled} "
          f"count {before_count}->{st['sub']['count']} rollback_rows={len(rollback_rows)}")
    check("新主台账记录该号为 rolled_back",
          any(l["seq_value"] == rolled and l["kind"] == "rolled_back"
              for l in st["sub"]["ledger"]))

    # 切主日志落在新主本地、且不复制到旧主
    check("新主本地有 success 切主日志",
          any(l["result"] == "success" for l in st["sub"]["logs"]))
    check("switchover_log 未复制到旧主", len(st["primary"]["logs"]) == 0)


# ---------------------------------------------------------------- 场景三
def scenario_timeout():
    print("\n=== 场景 3：追平超时，后来追平也不翻案 ===")
    post("/reset")
    time.sleep(1.0)
    st = status()
    check("重置后回到旧主写入", st["snap"]["phase"] == "idle"
          and st["snap"]["writer"] == "old_primary")

    post("/write", content="超时场景记录 E")
    time.sleep(0.5)

    # 暂停订阅，制造无法追平
    post("/subscription/pause")
    st = status()
    check("订阅已暂停", st["sub_enabled"] is False)

    post("/write", content="暂停期间旧主记录 F")
    post("/rollback_take")

    # 极短时限切主（50ms 内不可能追平）
    post("/switchover/start", deadline_ms=50)

    # 停写窗口写入应被拒绝
    time.sleep(0.02)
    r = requests.post(BASE + "/write", data={"content": "停写窗口应被拒"},
                      timeout=10, allow_redirects=True)
    check("停写窗口拒绝写入", "停写窗口" in r.text)

    st = wait_phase(("timeout", "success"))
    snap = st["snap"]
    check("切主超时落定", snap["phase"] == "timeout", f"phase={snap['phase']}")
    check("超时轮次记录了停写时长(≈时限)", snap["stopped_ms"] is not None,
          f"stopped_ms={snap['stopped_ms']}")
    check("超时后写入去向恢复为旧主", snap["writer"] == "old_primary")

    # 超时后继续写旧主
    post("/write", content="超时后继续写旧主 G")
    st = status()
    ids_now = ids(st["primary"]["records"])
    check("超时后新记录写入旧主", st["primary"]["count"] == 3
          and st["snap"]["writer"] == "old_primary")
    # 回滚取号已消耗编号 3，故后续提交记录编号为 1,2,4 —— 编号不回填，符合序列语义
    check("旧主编号不回填(1,2,4)，写入始终留在旧主", ids_now == [1, 2, 4],
          f"ids={ids_now}")
    check("旧主本地有 timeout 切主日志",
          any(l["result"] == "timeout" for l in st["primary"]["logs"]))

    # 恢复订阅，等待后来追平
    post("/subscription/resume")
    st = wait_replica_caught_up(timeout=15)
    check("恢复订阅后两库最终追平",
          st["primary"]["count"] == st["sub"]["count"]
          and ids(st["primary"]["records"]) == ids(st["sub"]["records"]),
          f"p={st['primary']['count']} s={st['sub']['count']}")
    check("追平后回滚台账也到达订阅库",
          st["primary"]["max_issued"] == st["sub"]["max_issued"])

    # 关键断言：后来追平不能让这轮切主生效
    time.sleep(0.5)
    st = status()
    check("后来追平后这轮切主仍不生效（phase 仍 timeout）",
          st["snap"]["phase"] == "timeout")
    post("/write", content="追平后仍写旧主 H")
    st = status()
    check("追平后写入仍去旧主", st["snap"]["writer"] == "old_primary"
          and st["primary"]["count"] == 4)
    check("历史轮次保留 timeout 终态",
          any(h["result"] == "timeout" for h in st["snap"]["history"]))

    # 下一轮切主在订阅正常时可以成功（状态机可重新发起）
    post("/switchover/start", deadline_ms=5000)
    st = wait_phase(("success", "timeout"))
    check("新一轮切主可重新发起并成功", st["snap"]["phase"] == "success",
          f"phase={st['snap']['phase']}")
    check("新轮次号 > 上一轮（轮次递增）", st["snap"]["round"] >= 2)
    post("/write", content="二次切主后写新主 I")
    st = status()
    check("二次切主后写入新主且编号越过旧主全部号(含回滚)",
          st["snap"]["writer"] == "new_primary"
          and max(ids(st["sub"]["records"])) == st["primary"]["max_issued"] + 1)


if __name__ == "__main__":
    try:
        scenario_normal_and_rollback()
        scenario_timeout()
    except Exception as exc:
        print(f"\n[ERROR] 测试执行异常: {exc!r}")
        FAIL += 1
    print("\n================ 测试汇总 ================")
    print(f"通过 {PASS} 项，失败 {FAIL} 项")
    sys.exit(1 if FAIL else 0)
