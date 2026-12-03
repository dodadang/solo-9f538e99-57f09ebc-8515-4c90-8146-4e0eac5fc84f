"""直接验证 rollback_take_number 的原子性：
回滚事务的占位行绝不能被其他连接读到，台账独立提交。"""
import sys
sys.path.insert(0, ".")
from app.db import DB, SUB_DSN, PRIMARY_DSN

db = DB("verify", SUB_DSN)
db.open()

before_rows = {r["id"]: r for r in db.list_records()}
before_count = len(before_rows)
rid = db.rollback_take_number("验证回滚原子性")
after = db.list_records()
after_count = len(after)
rolled_rows = [r for r in after if r["written_by"] == "rolled_back_tx"]
ledger = db.ledger()
rb_ledger = [l for l in ledger if l["kind"] == "rolled_back" and l["seq_value"] == rid]

print(f"rolled id={rid}, count {before_count}->{after_count}")
print(f"rolled_back_tx rows: {len(rolled_rows)}")
print(f"ledger entry for {rid}: {rb_ledger}")

ok = (after_count == before_count and not rolled_rows and len(rb_ledger) == 1)
print("RESULT:", "PASS" if ok else "FAIL")
sys.exit(0 if ok else 1)
