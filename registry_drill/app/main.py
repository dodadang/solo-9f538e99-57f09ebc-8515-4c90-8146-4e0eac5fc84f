"""Flask 演练页：写入、回滚取号、订阅暂停/恢复、限时切主。"""
from __future__ import annotations

import os
import time

from flask import Flask, flash, redirect, render_template, request

from .db import DB, PRIMARY_DSN, SUB_DSN, FAULT_STALL_KIND, FAULT_STALL_SEC, WriteFenceError
from .switchover import SwitchoverManager, RejectedDuringStopWrite

app = Flask(__name__)
app.secret_key = "registry-drill-local-secret"

primary = DB("old_primary", PRIMARY_DSN)
sub = DB("subscriber", SUB_DSN)
mgr = SwitchoverManager(primary, sub)


@app.route("/status.json")
def status_json():
    """自动化测试用：返回状态机与两库关键数据的 JSON 快照。"""
    snap = mgr.snapshot()
    payload = {"snap": snap}
    for label, db in (("primary", primary), ("sub", sub)):
        try:
            payload[label] = {
                "ok": True,
                "records": db.list_records(),
                "ledger": db.ledger(),
                "max_issued": db.max_issued(),
                "count": db.count_records(),
                "logs": db.list_switchover_log(),
            }
        except Exception as exc:
            payload[label] = {"ok": False, "error": str(exc)}
    try:
        payload["sub_enabled"] = sub.subscription_enabled()
        payload["sub_lsn"] = sub.subscription_lsn()
        payload["primary_lsn"] = primary.primary_wal_lsn()
    except Exception as exc:
        payload["sub_status_error"] = str(exc)
    # 统一转成可 JSON 序列化的原生类型
    return app.json.response(_jsonify(payload))


def _jsonify(obj):
    from datetime import datetime
    if isinstance(obj, dict):
        return {k: _jsonify(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [_jsonify(v) for v in obj]
    if isinstance(obj, datetime):
        return obj.isoformat()
    return obj


@app.route("/")
def index():
    snap = mgr.snapshot()
    info = {
        "primary_ok": primary.ping(),
        "sub_ok": sub.ping(),
        "sub_enabled": None,
        "lag_rows": [],
        "primary_records": [],
        "sub_records": [],
        "primary_ledger": [],
        "sub_ledger": [],
        "primary_logs": [],
        "sub_logs": [],
        "sub_lsn": None,
        "primary_lsn": None,
        "primary_max_issued": None,
        "sub_max_issued": None,
    }
    errors = []
    try:
        info["sub_enabled"] = sub.subscription_enabled()
    except Exception as exc:
        errors.append(f"订阅状态读取失败: {exc}")
    try:
        info["lag_rows"] = primary.replication_lag_rows()
    except Exception as exc:
        errors.append(f"复制槽读取失败: {exc}")
    for db, key_rec, key_led, key_log, key_max in (
        (primary, "primary_records", "primary_ledger", "primary_logs", "primary_max_issued"),
        (sub, "sub_records", "sub_ledger", "sub_logs", "sub_max_issued"),
    ):
        try:
            info[key_rec] = db.list_records()
            info[key_led] = db.ledger()
            info[key_log] = db.list_switchover_log()
            info[key_max] = db.max_issued()
        except Exception as exc:
            errors.append(f"{db.name} 读取失败: {exc}")
    try:
        info["primary_lsn"] = primary.primary_wal_lsn()
    except Exception as exc:
        errors.append(f"主库 LSN 读取失败: {exc}")
    try:
        info["sub_lsn"] = sub.subscription_lsn()
    except Exception as exc:
        errors.append(f"订阅 LSN 读取失败: {exc}")
    return render_template("index.html", snap=snap, info=info, errors=errors)


def _maybe_stall(kind: str) -> None:
    """演练故障注入：请求已接单（在途已登记）、但在开事务发号前挂起。
    仅当 FAULT_STALL 环境变量匹配时生效，用于复现切主并发交错。"""
    if FAULT_STALL_KIND in (kind, "both"):
        time.sleep(FAULT_STALL_SEC)


@app.route("/write", methods=["POST"])
def write_record():
    content = (request.form.get("content") or "").strip() or "(空内容)"
    # 接单即登记在途；若正处停写窗口，在发号前明确退回
    try:
        req_id = mgr.begin_request("write", detail=content[:30])
    except RejectedDuringStopWrite as exc:
        flash(f"停写窗口拒绝新登记（发号前退回）：{exc}", "error")
        return redirect("/")
    try:
        _maybe_stall("write")
        target = mgr.current_writer_db()
        new_id = target.insert_record(content, mgr.state.writer)
        flash(f"已写入 {target.name}，编号 {new_id}（去向: {mgr.state.writer}）", "ok")
    except WriteFenceError as exc:
        # 迟到请求被旧主围栏拒绝：明确退回，不产生任何编号/记录
        flash(
            f"该请求已被旧主写围栏退回（切主已完成，旧主不再接受写入）：{exc}；"
            "请以新主为写入目标重试。",
            "error",
        )
    except RejectedDuringStopWrite as exc:
        flash(f"停写窗口拒绝写入（发号前退回）：{exc}", "error")
    except Exception as exc:
        flash(f"写入失败: {exc}", "error")
    finally:
        mgr.end_request(req_id)
    return redirect("/")


@app.route("/rollback_take", methods=["POST"])
def rollback_take():
    try:
        req_id = mgr.begin_request("rollback_take", detail="模拟取号后回滚")
    except RejectedDuringStopWrite as exc:
        flash(f"停写窗口拒绝取号（发号前退回）：{exc}", "error")
        return redirect("/")
    try:
        _maybe_stall("rollback")
        target = mgr.current_writer_db()
        rid = target.rollback_take_number()
        flash(
            f"已在 {target.name} 模拟取号 {rid} 后回滚：pub_records 无此记录，"
            f"台账以 rolled_back 留痕（切主时新主序列必须越过它）",
            "warn",
        )
    except WriteFenceError as exc:
        flash(
            f"该取号请求已被旧主写围栏退回（切主已完成，旧主不再发号）：{exc}；"
            "请以新主为写入目标重试。",
            "error",
        )
    except RejectedDuringStopWrite as exc:
        flash(f"停写窗口拒绝取号（发号前退回）：{exc}", "error")
    except Exception as exc:
        flash(f"回滚取号失败: {exc}", "error")
    finally:
        mgr.end_request(req_id)
    return redirect("/")


@app.route("/subscription/<action>", methods=["POST"])
def subscription_action(action):
    if action not in ("pause", "resume"):
        flash("未知订阅动作", "error")
        return redirect("/")
    try:
        sub.set_subscription(enable=(action == "resume"))
        flash(f"订阅已{'恢复（ENABLE）' if action == 'resume' else '暂停（DISABLE）'}", "ok")
    except Exception as exc:
        flash(f"订阅操作失败: {exc}", "error")
    return redirect("/")


@app.route("/switchover/start", methods=["POST"])
def switchover_start():
    try:
        deadline = int(request.form.get("deadline_ms", "5000"))
    except ValueError:
        flash("时限必须是整数毫秒", "error")
        return redirect("/")
    result = mgr.start(deadline)
    if result["ok"]:
        flash(f"第 {result['round']} 轮切主已发起，停写等待 {deadline}ms", "warn")
    else:
        flash(result["error"], "error")
    return redirect("/")


@app.route("/reset", methods=["POST"])
def reset_all():
    try:
        mgr.reset()
        flash("演练已重置：业务数据清空、订阅重建、状态机归零", "ok")
    except Exception as exc:
        flash(f"重置失败: {exc}", "error")
    return redirect("/")


def startup() -> None:
    """建池并幂等确保对象齐全（Docker 初始化脚本已建对象，这里再兜底）。"""
    primary.open()
    sub.open()
    primary.ensure_schema()
    sub.ensure_schema()
    primary.ensure_publication()
    sub.ensure_subscription(primary.dsn)


# 模块导入即初始化（gunicorn/flask run 与 python -m 两种启动方式都覆盖）
if os.environ.get("SKIP_STARTUP") != "1":
    startup()


if __name__ == "__main__":
    port = int(os.environ.get("FLASK_PORT", "8000"))
    app.run(host="0.0.0.0", port=port, threaded=True)
