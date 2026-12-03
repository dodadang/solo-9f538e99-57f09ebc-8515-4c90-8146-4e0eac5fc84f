# 发布登记 · PostgreSQL 逻辑订阅 / 限时切主演练

用 Flask + psycopg3 做的演练页，配合两套 PostgreSQL（旧主库 + 订阅库），
演示发布记录的逻辑复制、回滚取号留痕、订阅暂停/恢复，以及**带时限的切主**。

## 一、架构与数据模型

```
值班员 ──HTTP──> Flask 演练页 (:8000)
                   │
        ┌──────────┴───────────┐
        ▼                      ▼
  旧主库 db_primary       订阅库 db_sub
  (:5432 / 本地5544)      (:5432 / 本地5545)
  publication reg_pub ──逻辑复制──> subscription reg_sub
  复制槽 reg_slot
```

| 对象 | 说明 | 是否参与逻辑复制 |
| --- | --- | --- |
| `pub_records` | 发布记录表（内置），主键 `id` 取自 `reg_seq` | 是 |
| `seq_ledger` | 取号台账，每次取号留痕，区分 `committed` / `rolled_back` | 是 |
| `reg_seq` | 自增编号序列（序列本身不被逻辑复制，两端各自维护） | 否 |
| `switchover_log` | 切主日志，只写当前主库本地 | 否 |

### 回滚取号如何被新主感知（关键设计）

序列 `reg_seq` 不会被逻辑复制，单纯回滚一个 `nextval` 无法把“曾经发出过的号”
带到订阅库。因此「模拟取号后回滚」拆成两笔事务：

1. 事务 A：`nextval` 取号并向 `pub_records` 插入占位行，随后 **rollback**
   —— 占位行不留下，号被序列消耗；
2. 事务 B（独立、提交）：把该号以 `kind='rolled_back'` 写入 `seq_ledger`。

台账随逻辑复制到达订阅库，切主时新主以台账 `max(seq_value)` 为准抬升本地序列，
保证**新编号严格大于旧主发过的所有号，包括回滚的号**。

## 二、切主状态机

```
idle（写旧主）
  │  发起切主（带 deadline_ms）
  ▼
waiting（停写：两库都拒绝写入，记录停写起始时刻）
  │  轮询追平判定（50ms 间隔）
  ├─ 时限内满足全部条件 ──> success：禁用订阅 → 同步 IDENTITY 序列 →
  │                          setval 抬升 reg_seq → 此后只写新主
  └─ 超时仍未追平 ────────> timeout：恢复写旧主，终态锁定；
                             即使订阅后来追平，本轮也不再翻案
```

追平判定以**数据级一致性**为权威标准（不用裸 LSN 比较）：

- 两库 `pub_records` 条数相等、`id` 集合完全相等；
- 两库 `seq_ledger` 的最大已发号相等。

> 为什么不比 `sub_lsn >= pg_current_wal_lsn()`：后者包含最后一笔业务事务之后的
> 系统 WAL（序列状态等），而订阅端 `srsublsn` 只标记最后一笔已回放事务，
> 二者天然不保证相等，裸比 LSN 会把“已追平”误判为“未追平”。LSN 仍在页面展示。

切主成功收尾的两个易错点已处理：

- 逻辑复制不推进订阅库 `IDENTITY` 底层序列，转正前 `setval` 同步
  `seq_ledger_id_seq` / `switchover_log_id_seq`，避免本地插入主键冲突；
- `setval('reg_seq', max_issued, true)` 后，下一个 `nextval` = `max_issued + 1`。

页面展示：两库记录与台账、当前写入去向、订阅状态、复制延迟、切主阶段/结果、
**停写时长**（waiting 进入到终态落定的毫秒数）、历史轮次。

## 三、运行方式

### 方式 A：Docker Compose（题目要求形态）

```bash
docker compose up --build
# 打开 http://localhost:8000
```

`db_primary` / `db_sub` 首次启动时分别执行
`sql/primary_init.sql` / `sql/sub_init.sql` 自动建表、建发布、挂订阅。

### 方式 B：本机裸 PostgreSQL（当前环境无 Docker 时的等效演练）

仓库脚本支持用解压到用户目录的 PostgreSQL 15 二进制跑两套实例：

```bash
scripts/dev_pg_start.sh     # initdb 并启动 5544(旧主)/5545(订阅)，初始化复制
scripts/dev_web_start.sh    # 启动 Flask（默认 :8000）
scripts/dev_pg_stop.sh --purge   # 停止并清理数据目录
```

## 四、页面操作与三个演练场景

页面按钮：写入发布记录 / 模拟取号后回滚 / 暂停订阅 / 恢复订阅 /
发起限时切主（可填时限 ms）/ 重置演练。

1. **正常接管**：写几条记录 → 发起 5000ms 切主 → 时限内追平 → success；
   旧主已提交记录全部可在订阅库查到，此后写入只去新主，新号越过旧主全部编号。
2. **回滚取号**：点「模拟取号后回滚」→ `pub_records` 无占位行、台账留 `rolled_back`；
   切主后新主首号严格越过该回滚号。
3. **追平超时**：先「暂停订阅」→ 发起 50ms 极短时限切主 → 必然 timeout，
   继续写旧主；再「恢复订阅」等它追平 —— 这轮切主仍保持 timeout 不翻案，
   写入仍去旧主；之后可重新发起新一轮切主并成功。

## 五、自动化测试

```bash
python tests/e2e_test.py      # 通过演练页 HTTP 接口驱动的端到端测试（40 项断言）
python tests/verify_rollback.py  # 直接验证回滚事务原子性
```

另提供 `GET /status.json` 输出状态机与两库数据快照，供自动化核对。

## 六、已实现 / 实测 / 待补

### 已实现

- Docker Compose 一键起网页 + 两套 PostgreSQL，初始化逻辑发布/订阅与内置记录表；
- Flask + psycopg3 演练页：写入、回滚取号、订阅暂停/恢复、限时切主、重置；
- 回滚取号两事务设计，使回滚号经台账随复制到达订阅库；
- 切主状态机（idle/waiting/success/timeout）、停写窗口拒写、停写时长统计；
- 数据级追平判定、IDENTITY 序列同步、reg_seq 抬升，保证新号严格大于旧主全部号；
- 超时终态锁定，后来追平不翻案；
- 页面展示两库记录/台账、写入去向、复制延迟、切主结果与停写时长。

### 实测（本地裸 PostgreSQL 15.20 双实例，连续多轮）

- 端到端 40 项断言全部通过，连跑 3 次稳定全绿；
- 正常接管：切主后旧主记录在订阅库全量可查、写入切到新主、新号越过回滚号；
- 回滚取号：占位行随事务回滚不落库、台账 `rolled_back` 留痕并同步；
- 追平超时：50ms 时限稳定 timeout，恢复订阅追平后状态仍 timeout、写入仍在旧主；
- 修复的真实缺陷：连接池 autocommit 状态未还原导致回滚失效、
  CREATE SUBSCRIPTION 不能用绑定参数、IDENTITY 序列不随复制推进、
  裸 LSN 比较误判追平。

### 待补 / 局限

- Docker Compose 文件已编写但**本环境无 Docker，未实机 `docker compose up` 验证**，
  仅以等价的本机双 PostgreSQL 实例完成全部功能与端到端测试；
- 切主状态保存在应用内存，多进程/多副本部署需外置（如 Redis/DB）；
- 演练聚焦单向上行复制；切主后未自动建立“新主→旧主”的反向复制，
  旧主仅保留历史数据，不再接收新写；
- 未做连接失败重试、鉴权与生产级加固，定位为演练用途。
