#!/usr/bin/env bash
# 无 Docker 环境下的等效演练：用解压在用户目录的 PostgreSQL 15 二进制
# 启动两套实例（旧主 5544 / 订阅库 5545），初始化逻辑发布与订阅。
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
PGHOME="${PG_LOCAL_HOME:-$HOME/pgsql/usr}"
PGBIN="$PGHOME/lib/postgresql/15/bin"
DATAROOT="${PG_DATA_ROOT:-$HOME/pg_drill}"
PRIMARY_DATA="$DATAROOT/primary"
SUB_DATA="$DATAROOT/sub"
export LD_LIBRARY_PATH="$PGHOME/lib/x86_64-linux-gnu:$PGHOME/lib/postgresql/15/lib:${LD_LIBRARY_PATH:-}"

mkdir -p "$DATAROOT"

start_instance() {
  local name="$1" data="$2" port="$3"
  if [ -d "$data" ]; then
    echo "[$name] 数据目录已存在，跳过 initdb"
  else
    echo "[$name] initdb -> $data"
    "$PGBIN/initdb" -D "$data" -U drill --auth=trust --locale=C --encoding=UTF8 >/dev/null
    cat >> "$data/postgresql.conf" <<EOF
port = $port
unix_socket_directories = '/tmp'
listen_addresses = '127.0.0.1'
wal_level = logical
max_wal_senders = 10
max_replication_slots = 10
hot_standby = on
fsync = off
synchronous_commit = off
full_page_writes = off
EOF
  fi
  if ! "$PGBIN/pg_ctl" -D "$data" status >/dev/null 2>&1; then
    "$PGBIN/pg_ctl" -D "$data" -l "$DATAROOT/$name.log" -w start
  fi
  echo "[$name] 已在端口 $port 运行"
}

start_instance primary "$PRIMARY_DATA" 5544
start_instance sub "$SUB_DATA" 5545

# 建库（initdb 只建了默认库 postgres）
"$PGBIN/psql" -h 127.0.0.1 -p 5544 -U drill -d postgres -tc "SELECT 1 FROM pg_database WHERE datname='registry'" | grep -q 1 \
  || "$PGBIN/psql" -h 127.0.0.1 -p 5544 -U drill -d postgres -c "CREATE DATABASE registry"
"$PGBIN/psql" -h 127.0.0.1 -p 5545 -U drill -d postgres -tc "SELECT 1 FROM pg_database WHERE datname='registry'" | grep -q 1 \
  || "$PGBIN/psql" -h 127.0.0.1 -p 5545 -U drill -d postgres -c "CREATE DATABASE registry"

# 旧主：表 + 发布 + 复制槽
"$PGBIN/psql" -h 127.0.0.1 -p 5544 -U drill -d registry -v ON_ERROR_STOP=1 -f "$ROOT/sql/primary_init.sql" >/dev/null
# 订阅库：表结构 + 订阅（本地连接串替换容器主机名）
"$PGBIN/psql" -h 127.0.0.1 -p 5545 -U drill -d registry -v ON_ERROR_STOP=1 -f "$ROOT/sql/sub_init_local.sql"

echo "两套 PostgreSQL 已就绪："
echo "  旧主  127.0.0.1:5544 (publication reg_pub, slot reg_slot)"
echo "  订阅  127.0.0.1:5545 (subscription reg_sub)"
