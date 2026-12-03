#!/usr/bin/env bash
# 停止并清理本地两套 PostgreSQL（含数据目录），恢复到未初始化状态。
set -euo pipefail
PGHOME="${PG_LOCAL_HOME:-$HOME/pgsql/usr}"
PGBIN="$PGHOME/lib/postgresql/15/bin"
DATAROOT="${PG_DATA_ROOT:-$HOME/pg_drill}"
export LD_LIBRARY_PATH="$PGHOME/lib/x86_64-linux-gnu:$PGHOME/lib/postgresql/15/lib:${LD_LIBRARY_PATH:-}"
for d in primary sub; do
  if [ -d "$DATAROOT/$d" ]; then
    "$PGBIN/pg_ctl" -D "$DATAROOT/$d" stop -m fast || true
  fi
done
[ "${1:-}" = "--purge" ] && rm -rf "$DATAROOT" && echo "已删除 $DATAROOT"
echo "停止完成"
