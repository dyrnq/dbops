#!/usr/bin/env bash
#
# 端到端测试：对着真实的 MySQL / PostgreSQL，把每个子命令都跑一遍并校验输出。
#
# 脚本自己负责准备环境，跑完再收拾干净，不依赖 CI 里额外写步骤：
#   1. 拉起 MySQL / PostgreSQL 容器
#   2. 建测试用的 schema 和表
#   3. 生成 <user.home>/.dbops/config.yaml（测完原样还回去）
#   4. 逐个子命令跑一遍并断言
#   5. 拆容器
#
# 用法:
#   ./e2e-test.sh <可执行文件或 jar> [期望版本号]
#
# 环境变量:
#   MYSQL_IMAGE / PG_IMAGE     容器镜像，默认 mysql:8.4 / postgres:16-alpine
#   MYSQL_PORT / PG_PORT       映射到宿主机的端口，默认 13399 / 15432
#   E2E_KEEP_CONTAINERS=1      测完不拆容器，方便手工排查
#   E2E_DB_MODE=docker|local   怎么连数据库：
#                               docker（默认）自己拉容器起 MySQL / PostgreSQL；
#                               local 用已经在跑的本机数据库（macOS 的 runner
#                               没有 docker，只能这样，见 macos-db-setup.sh）
#
set -Eeo pipefail

BIN="${1:-}"
EXPECT_VERSION="${2:-}"

if [ -z "${BIN}" ]; then
  echo "usage: $0 <binary|jar> [expected-version]" >&2
  exit 2
fi
if [ ! -e "${BIN}" ]; then
  echo "binary not found: ${BIN}" >&2
  exit 2
fi

MYSQL_IMAGE="${MYSQL_IMAGE:-mysql:8.4}"
PG_IMAGE="${PG_IMAGE:-postgres:16-alpine}"
MYSQL_PORT="${MYSQL_PORT:-13399}"
PG_PORT="${PG_PORT:-15432}"
MYSQL_PASSWORD="${MYSQL_PASSWORD:-root}"
PG_PASSWORD="${PG_PASSWORD:-root}"
DB_MODE="${E2E_DB_MODE:-docker}"

if [ "${DB_MODE}" != "docker" ] && [ "${DB_MODE}" != "local" ]; then
  echo "E2E_DB_MODE 只支持 docker / local，收到的是 '${DB_MODE}'" >&2
  exit 2
fi

# 本机模式：MySQL / PostgreSQL 是 Homebrew 装的 keg-only 版本，
# 它们的命令行不在 PATH 上，这里补进去
if [ "${DB_MODE}" = "local" ] && command -v brew >/dev/null 2>&1; then
  for formula in "${MYSQL_FORMULA:-mysql@8.4}" "${PG_FORMULA:-postgresql@16}"; do
    PATH="$(brew --prefix "${formula}")/bin:${PATH}"
  done
  export PATH
fi

MYSQL_CONTAINER="dbops-e2e-mysql"
PG_CONTAINER="dbops-e2e-pg"

SCHEMA_A="${SCHEMA_A:-dbops_e2e_a}"
SCHEMA_B="${SCHEMA_B:-dbops_e2e_b}"
TABLE_A="t_user"
TABLE_A2="t_role"
TABLE_B="t_item"
PG_SCHEMA="public"
PG_SCHEMA_B="${PG_SCHEMA_B:-dbops_e2e_pg_b}"
PG_TABLE="pg_e2e_t"

FAILED=0

step() { printf '\n=== %s ===\n' "$*"; }
ok() { printf '  [ok]   %s\n' "$*"; }
fail() {
  printf '  [FAIL] %s\n' "$*"
  FAILED=1
}

# E2E_VERBOSE=1 时把每条命令的原始输出打出来，方便排查
dump() {
  if [ "${E2E_VERBOSE:-0}" = "1" ]; then
    printf -- '--- %s ---\n%s\n' "$1" "$2"
  fi
}

# --------------------------------------------------------------------------
# 准备
# --------------------------------------------------------------------------
APP_HOME="${HOME}"
if command -v java >/dev/null 2>&1; then
  detected="$(java -XshowSettings:properties -version 2>&1 | sed -n 's/^ *user\.home = //p' | head -1)"
  if [ -n "${detected}" ]; then
    APP_HOME="${detected}"
  fi
fi

CONFIG_DIR="${APP_HOME}/.dbops"
CONFIG_FILE="${CONFIG_DIR}/config.yaml"
WORK_DIR="$(mktemp -d)"
BACKUP_FILE=""

cleanup() {
  # 把原来的 config.yaml 还回去
  if [ -n "${BACKUP_FILE}" ] && [ -f "${BACKUP_FILE}" ]; then
    mkdir -p "${CONFIG_DIR}"
    cp "${BACKUP_FILE}" "${CONFIG_FILE}"
    rm -f "${BACKUP_FILE}"
  elif [ -f "${CONFIG_FILE}" ]; then
    rm -f "${CONFIG_FILE}"
  fi
  rm -rf "${WORK_DIR}"

  if [ "${DB_MODE}" = "docker" ] && [ "${E2E_KEEP_CONTAINERS:-0}" != "1" ]; then
    docker rm -f "${MYSQL_CONTAINER}" "${PG_CONTAINER}" >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT

# jar 用 java -jar 跑，native 可执行文件直接跑
IS_JAR=false
case "${BIN}" in
  *.jar) IS_JAR=true ;;
esac

run_dbops() {
  if [ "${IS_JAR}" = "true" ]; then
    java -Duser.home="${APP_HOME}" -jar "${BIN}" "$@"
  else
    "${BIN}" "$@"
  fi
}

# assert <标签> <输出里必须匹配的正则> <命令...>
assert() {
  local label="$1"
  shift
  local expect="$1"
  shift
  local out rc
  if out="$(run_dbops "$@" 2>&1)"; then
    rc=0
  else
    rc=$?
  fi
  if [ "${rc}" -ne 0 ]; then
    fail "${label}: 命令失败(rc=${rc})"
    echo "${out}" | tail -10
    return
  fi
  dump "${label}" "${out}"
  if [ -n "${expect}" ] && ! grep -qE "${expect}" <<<"${out}"; then
    fail "${label}: 输出里找不到 /${expect}/"
    echo "${out}" | tail -10
    return
  fi
  ok "${label}"
}

# assert_fails <标签> <输出里必须匹配的正则> <命令...>
# 命令应当失败(非 0 退出码),并且错误提示里能匹配到给定的正则
assert_fails() {
  local label="$1"
  shift
  local expect="$1"
  shift
  local out rc
  if out="$(run_dbops "$@" 2>&1)"; then
    rc=0
  else
    rc=$?
  fi
  if [ "${rc}" -eq 0 ]; then
    fail "${label}: 命令本该失败,却返回了 0"
    echo "${out}" | tail -10
    return
  fi
  if [ -n "${expect}" ] && ! grep -qE "${expect}" <<<"${out}"; then
    fail "${label}: 报错信息里找不到 /${expect}/"
    echo "${out}" | tail -10
    return
  fi
  ok "${label}"
}

step "准备数据库容器"
if [ "${DB_MODE}" = "docker" ]; then
  docker rm -f "${MYSQL_CONTAINER}" "${PG_CONTAINER}" >/dev/null 2>&1 || true
  docker run -d --name "${MYSQL_CONTAINER}" \
    -e MYSQL_ROOT_PASSWORD="${MYSQL_PASSWORD}" -p "${MYSQL_PORT}:3306" "${MYSQL_IMAGE}" >/dev/null
  docker run -d --name "${PG_CONTAINER}" \
    -e POSTGRES_PASSWORD="${PG_PASSWORD}" -p "${PG_PORT}:5432" "${PG_IMAGE}" >/dev/null
else
  echo "本机模式：用已经在跑的 MySQL(:${MYSQL_PORT}) / PostgreSQL(:${PG_PORT})"
fi

# 探活：容器里 exec 进去问，本机就直接问
mysql_ping() {
  if [ "${DB_MODE}" = "docker" ]; then
    docker exec "${MYSQL_CONTAINER}" mysqladmin ping -h 127.0.0.1 -uroot -p"${MYSQL_PASSWORD}" --silent >/dev/null 2>&1
  else
    mysqladmin ping -h 127.0.0.1 -P "${MYSQL_PORT}" -uroot -p"${MYSQL_PASSWORD}" --silent >/dev/null 2>&1
  fi
}

pg_ping() {
  if [ "${DB_MODE}" = "docker" ]; then
    docker exec "${PG_CONTAINER}" pg_isready -U postgres >/dev/null 2>&1
  else
    pg_isready -h 127.0.0.1 -p "${PG_PORT}" -U postgres >/dev/null 2>&1
  fi
}

echo "等待 MySQL / PostgreSQL 就绪..."
mysql_ready=0
pg_ready=0
for i in $(seq 1 120); do
  if [ "${mysql_ready}" -eq 0 ] && mysql_ping; then
    mysql_ready=1
  fi
  if [ "${pg_ready}" -eq 0 ] && pg_ping; then
    pg_ready=1
  fi
  if [ "${mysql_ready}" -eq 1 ] && [ "${pg_ready}" -eq 1 ]; then
    echo "就绪，用了 ${i} 秒"
    break
  fi
  sleep 2
done
if [ "${mysql_ready}" -ne 1 ] || [ "${pg_ready}" -ne 1 ]; then
  echo "数据库没能在预期时间内就绪" >&2
  if [ "${DB_MODE}" = "docker" ]; then
    docker logs "${MYSQL_CONTAINER}" 2>&1 | tail -20 >&2 || true
  fi
  exit 1
fi

step "造测试数据"
if [ "${DB_MODE}" = "docker" ]; then
  mysql_exec() { docker exec "${MYSQL_CONTAINER}" mysql -h 127.0.0.1 -uroot -p"${MYSQL_PASSWORD}" "$@"; }
  psql_exec() { docker exec "${PG_CONTAINER}" psql -U postgres "$@"; }
else
  mysql_exec() { mysql -h 127.0.0.1 -P "${MYSQL_PORT}" -uroot -p"${MYSQL_PASSWORD}" "$@"; }
  psql_exec() { psql -h 127.0.0.1 -p "${PG_PORT}" -U postgres -d postgres "$@"; }
fi

# 从标准输入读 SQL 执行。
# docker 模式要加 -i 才能把宿主机的标准输入送进容器。
mysql_run_sql() {
  if [ "${DB_MODE}" = "docker" ]; then
    docker exec -i "${MYSQL_CONTAINER}" mysql -h 127.0.0.1 -uroot -p"${MYSQL_PASSWORD}" "$@"
  else
    mysql -h 127.0.0.1 -P "${MYSQL_PORT}" -uroot -p"${MYSQL_PASSWORD}" "$@"
  fi
}
psql_run_sql() {
  if [ "${DB_MODE}" = "docker" ]; then
    docker exec -i "${PG_CONTAINER}" psql -U postgres "$@"
  else
    psql -h 127.0.0.1 -p "${PG_PORT}" -U postgres -d postgres "$@"
  fi
}

mysql_exec -e "
CREATE DATABASE IF NOT EXISTS ${SCHEMA_A};
CREATE DATABASE IF NOT EXISTS ${SCHEMA_B};
USE ${SCHEMA_A};
CREATE TABLE IF NOT EXISTS ${TABLE_A}(id BIGINT PRIMARY KEY AUTO_INCREMENT, name VARCHAR(32) NOT NULL, email VARCHAR(64), age INT, created_at DATETIME, remark TEXT) COMMENT='user table';
CREATE TABLE IF NOT EXISTS ${TABLE_A2}(id BIGINT PRIMARY KEY AUTO_INCREMENT, role_name VARCHAR(32) NOT NULL) COMMENT='role table';
INSERT INTO ${TABLE_A}(name, email, age) VALUES ('alice','alice@example.com',30);
USE ${SCHEMA_B};
CREATE TABLE IF NOT EXISTS ${TABLE_B}(id BIGINT PRIMARY KEY AUTO_INCREMENT, sku VARCHAR(32) NOT NULL) COMMENT='item table';
" >/dev/null
psql_exec -c \
  "CREATE TABLE IF NOT EXISTS ${PG_TABLE}(id INT PRIMARY KEY, note TEXT);" >/dev/null
# PostgreSQL 上要比两个 schema,再准备一个:里面有只在目标库才有的表,
# 还有一个和源库同名但字段不一样的表(多一个字段、少一个字段、类型也不一样)
psql_exec -c \
  "CREATE SCHEMA IF NOT EXISTS ${PG_SCHEMA_B};
   CREATE TABLE IF NOT EXISTS ${PG_SCHEMA_B}.pg_e2e_item(id INT PRIMARY KEY, sku VARCHAR(32) NOT NULL);
   CREATE TABLE IF NOT EXISTS ${PG_SCHEMA_B}.pg_e2e_cols(id INT PRIMARY KEY, note TEXT, extra_col INT);
   CREATE TABLE IF NOT EXISTS ${PG_SCHEMA}.pg_e2e_cols(id INT PRIMARY KEY, note VARCHAR(64), extra_col2 INT);" >/dev/null
ok "schema ${SCHEMA_A}/${SCHEMA_B} 和表已就位"

step "生成 config.yaml"
mkdir -p "${CONFIG_DIR}"
if [ -f "${CONFIG_FILE}" ]; then
  BACKUP_FILE="$(mktemp)"
  cp "${CONFIG_FILE}" "${BACKUP_FILE}"
fi
cat > "${CONFIG_FILE}" <<YAML
solon:
  logging:
    appender:
      console:
        enable: true
        level: ERROR
  dataSources:
    default:
      class: com.zaxxer.hikari.HikariDataSource
      jdbcUrl: jdbc:mysql://127.0.0.1:${MYSQL_PORT}/${SCHEMA_A}?characterEncoding=utf-8&useSSL=false&allowPublicKeyRetrieval=true
      driverClassName: com.mysql.cj.jdbc.Driver
      username: root
      password: ${MYSQL_PASSWORD}
    target:
      class: com.zaxxer.hikari.HikariDataSource
      jdbcUrl: jdbc:mysql://127.0.0.1:${MYSQL_PORT}/${SCHEMA_B}?characterEncoding=utf-8&useSSL=false&allowPublicKeyRetrieval=true
      driverClassName: com.mysql.cj.jdbc.Driver
      username: root
      password: ${MYSQL_PASSWORD}
    pg:
      class: com.zaxxer.hikari.HikariDataSource
      jdbcUrl: jdbc:postgresql://127.0.0.1:${PG_PORT}/postgres
      driverClassName: org.postgresql.Driver
      username: postgres
      password: ${PG_PASSWORD}
YAML
ok "${CONFIG_FILE}"

# --------------------------------------------------------------------------
# 逐个子命令
# --------------------------------------------------------------------------
step "version"
if out="$(run_dbops version 2>&1)"; then
  ver="$(echo "${out}" | tr -d '[:space:]')"
  if [ -n "${EXPECT_VERSION}" ] && [ "${ver}" != "${EXPECT_VERSION}" ]; then
    fail "version 不一致: got=${ver} want=${EXPECT_VERSION}"
  else
    ok "version = ${ver}"
  fi
else
  fail "version 命令失败"
  echo "${out}" | tail -10
fi

step "db —— 列出所有 schema"
assert "db 能列出 ${SCHEMA_A}" "\"SCHEMA_NAME\"[[:space:]]*:[[:space:]]*\"${SCHEMA_A}\"" db

step "tables —— 列出当前库的表"
assert "tables 能列出 ${TABLE_A}" "\"TABLE_NAME\"[[:space:]]*:[[:space:]]*\"${TABLE_A}\"" tables
assert "tables 能列出 ${TABLE_A2}" "\"TABLE_NAME\"[[:space:]]*:[[:space:]]*\"${TABLE_A2}\"" tables
assert "tables 支持 PostgreSQL 数据源" "\"table_name\"[[:space:]]*:[[:space:]]*\"${PG_TABLE}\"" tables --ds pg

step "exec —— 执行 SQL"
assert "exec 返回 select 1 的结果" '^\{"1":1\}$' exec -s "select 1"
assert "exec 能查到刚插入的数据" 'alice' exec -s "select name from ${TABLE_A}"
assert "exec 支持 PostgreSQL 数据源" '^\{"n":1\}$' exec --ds pg -s "select 1 as n"

step "variables —— 服务器变量"
assert "variables 返回了 version 变量" '"version"[[:space:]]*:' variables
assert "variables 支持 PostgreSQL 数据源" '"server_version"[[:space:]]*:' variables --ds pg
assert "variables --like 能按名字过滤" '"log_' variables --like 'log_%'
assert "variables --like 能精确到一个变量" '"innodb_buffer_pool_size"' \
  variables --like 'innodb_buffer_pool_size'
assert "variables --like 支持 PostgreSQL 数据源" '"log_' variables --ds pg --like 'log_%'
assert "variables --like 匹配不到时给空对象" '^\{\}$' variables --like 'nosuch_%'

step "info —— 服务器概要信息"
assert "info 返回了 java_version" '"java_version"[[:space:]]*:' info
assert "info 返回了数据库版本" '"version"[[:space:]]*:' info
assert "info 返回了当前库" "\"database\"[[:space:]]*:[[:space:]]*\"${SCHEMA_A}\"" info
assert "info 支持 PostgreSQL 数据源" '"version"[[:space:]]*:' info --ds pg
assert "info 在 PostgreSQL 上返回了当前库" '"database"[[:space:]]*:[[:space:]]*"postgres"' info --ds pg

step "process —— 连接列表"
assert "process 返回了进程列表" '"Id"[[:space:]]*:' process
assert "process 支持 PostgreSQL 数据源" '"Id"[[:space:]]*:' process --ds pg

step "explain —— 执行计划"
assert "explain 返回了执行计划" '"plan"[[:space:]]*:' explain -s "select * from ${TABLE_A}"
assert "explain 的计划里认得出表名" "\"table\"[[:space:]]*:[[:space:]]*\"${TABLE_A}\"" \
  explain -s "select * from ${TABLE_A}"
assert "explain 支持 PostgreSQL 数据源" '"dialect"[[:space:]]*:[[:space:]]*"PostgreSQL"' \
  explain --ds pg -s "select 1"
assert "explain --analyze 在 MySQL 上拿到真实耗时" 'actual time' \
  explain --analyze -s "select 1"
assert "explain --analyze 在 PostgreSQL 上拿到真实耗时" '"Actual Total Time"' \
  explain --ds pg --analyze -s "select 1"

step "desc —— 表结构"
assert "desc 能列出字段" "\"name\"[[:space:]]*:[[:space:]]*\"id\"" desc "${TABLE_A}"
assert "desc 能列出字段类型" "\"type\"[[:space:]]*:[[:space:]]*\"varchar\(" desc "${TABLE_A}"
assert "desc 能认出主键" "\"key\"[[:space:]]*:[[:space:]]*\"PRI\"" desc "${TABLE_A}"
assert "desc 能列出索引" '"indexes"[[:space:]]*:' desc "${TABLE_A}"
assert "desc 支持 PostgreSQL 数据源" "\"name\"[[:space:]]*:[[:space:]]*\"id\"" desc --ds pg "${PG_TABLE}"
assert "desc 在 PostgreSQL 上能认出主键" "\"key\"[[:space:]]*:[[:space:]]*\"PRI\"" desc --ds pg "${PG_TABLE}"
assert_fails "desc 遇到不存在的表要报错" '不存在' desc nosuchtable

step "ddl —— 建表语句"
assert "ddl 能给出建表语句" 'CREATE TABLE' ddl "${TABLE_A}"
assert "ddl 能带上表名" "\`${TABLE_A}\`" ddl "${TABLE_A}"
assert "ddl 能带上字段名" '`id`' ddl "${TABLE_A}"
assert "ddl 支持 PostgreSQL 数据源" 'CREATE TABLE' ddl --ds pg "${PG_TABLE}"
assert "ddl 在 PostgreSQL 上带出主键约束" 'PRIMARY KEY' ddl --ds pg "${PG_TABLE}"
assert_fails "ddl 遇到不存在的表要报错" '不存在' ddl nosuchtable

step "markdown —— 把库导成 Markdown 文档"
assert "markdown 能给出表头" '\| 序号 \| 名称 \| 描述 \| 类型 \| 键 \| 为空 \| 额外 \| 默认值 \|' markdown
assert "markdown 能带上表名" "#### [0-9]+、 ${TABLE_A}\$" markdown
assert "markdown 能带上字段名" '\| 1 \| `id`' markdown
assert "markdown 能带上表注释" 'user table' markdown
assert "markdown 能带上索引" 'PRIMARY' markdown
# 不给 -t 就是这个库的所有表
md_all="$(run_dbops markdown 2>&1)"
if [ "$(grep -c '^#### ' <<<"${md_all}" || true)" -eq 2 ] &&
  grep -qE "^#### [0-9]+、 ${TABLE_A}\$" <<<"${md_all}" &&
  grep -qE "^#### [0-9]+、 ${TABLE_A2}\$" <<<"${md_all}"; then
  ok "markdown 不给 -t 就是这个库的所有表"
else
  fail "markdown 不给 -t 的时候表不全"
  echo "${md_all}" | tail -10
fi
# -t 是逗号分隔的正则,只挑匹上的表
md_pick="$(run_dbops markdown -t "${TABLE_A}" 2>&1)"
if [ "$(grep -c '^#### ' <<<"${md_pick}" || true)" -eq 1 ] &&
  grep -qE "^#### [0-9]+、 ${TABLE_A}\$" <<<"${md_pick}"; then
  ok "markdown -t 能挑表"
else
  fail "markdown -t 挑表不对"
  echo "${md_pick}" | tail -10
fi
assert "markdown -l en 换表头" '\| SN \| Name \| Description \| Type \| Key \| Is Null \| Extra \| Default value \|' \
  markdown -l en
assert "markdown 支持 PostgreSQL 数据源" "#### [0-9]+、 ${PG_TABLE}\$" markdown --ds pg --schema public
assert_fails "markdown 遇到不支持的语言要报错" 'is not supported yet' markdown -l jp
# -o 写到文件里
markdown_out="${WORK_DIR}/schema.md"
if run_dbops markdown -t "${TABLE_A}" -o "${markdown_out}" >/dev/null 2>&1 &&
  grep -qE "^#### [0-9]+、 ${TABLE_A}\$" "${markdown_out}"; then
  ok "markdown -o 能写到文件里"
else
  fail "markdown -o 没写成文件"
fi

step "导出来的建表语句真能建出表"
# 建表语句不是"看着像",得真能执行。
# 换个地方建一遍 —— MySQL 换个库,PostgreSQL 换个 schema —— 免得和原来的表撞名字。
mysql_ddl="$(run_dbops ddl "${TABLE_A}")"
{
  printf 'CREATE DATABASE IF NOT EXISTS %s_copy;\n' "${SCHEMA_A}"
  printf 'USE %s_copy;\n' "${SCHEMA_A}"
  printf '%s\n' "${mysql_ddl}" | sed "s/\`${TABLE_A}\`/\`${TABLE_A}_copy\`/"
} >"${WORK_DIR}/mysql_ddl.sql"
if mysql_run_sql <"${WORK_DIR}/mysql_ddl.sql" >/dev/null 2>&1; then
  assert "MySQL 的建表语句能原样建出表来" "\"name\"[[:space:]]*:[[:space:]]*\"id\"" \
    desc --schema "${SCHEMA_A}_copy" "${TABLE_A}_copy"
else
  fail "MySQL 的建表语句执行不了"
  mysql_run_sql <"${WORK_DIR}/mysql_ddl.sql" 2>&1 | tail -5
fi
mysql_exec -e "DROP DATABASE IF EXISTS ${SCHEMA_A}_copy;" >/dev/null 2>&1 || true

pg_ddl="$(run_dbops ddl --ds pg "${PG_TABLE}")"
{
  printf 'CREATE SCHEMA IF NOT EXISTS ddl_copy;\n'
  printf '%s\n' "${pg_ddl}" |
    sed -e "s/\"[A-Za-z_][A-Za-z0-9_]*\"\.\"${PG_TABLE}\"/\"ddl_copy\".\"${PG_TABLE}_copy\"/g" \
      -e "s/\"${PG_TABLE}\"/\"${PG_TABLE}_copy\"/g"
} >"${WORK_DIR}/pg_ddl.sql"
if psql_run_sql <"${WORK_DIR}/pg_ddl.sql" >/dev/null 2>&1; then
  assert "PostgreSQL 的建表语句能原样建出表来" "\"name\"[[:space:]]*:[[:space:]]*\"id\"" \
    desc --ds pg --schema ddl_copy "${PG_TABLE}_copy"
else
  fail "PostgreSQL 的建表语句执行不了"
  psql_run_sql <"${WORK_DIR}/pg_ddl.sql" 2>&1 | tail -5
fi
psql_exec -c "DROP SCHEMA IF EXISTS ddl_copy CASCADE;" >/dev/null 2>&1 || true

step "kill —— 杀掉一个连接"
# 起一个跑长查询的连接,拿到它的 id,再杀掉 —— 顺带验证"真能杀掉",不只是返回一句 ok
mysql_exec -e "SELECT SLEEP(60);" &
SLEEPER=$!
SLEEP_ID=""
for i in $(seq 1 10); do
  SLEEP_ID="$(mysql_exec -N -B -e \
    "select id from information_schema.processlist where info like '%SLEEP(60)%' and id <> connection_id();" \
    | tr -d '[:space:]')"
  if [ -n "${SLEEP_ID}" ]; then
    break
  fi
  sleep 1
done
if [ -z "${SLEEP_ID}" ]; then
  fail "找不到可以用来测试 kill 的连接"
else
  assert "kill 能杀掉一个正在跑查询的连接" '"ok"[[:space:]]*:[[:space:]]*true' kill "${SLEEP_ID}"
  LEFT=1
  for i in $(seq 1 10); do
    LEFT="$(mysql_exec -N -B -e \
      "select count(*) from information_schema.processlist where id = ${SLEEP_ID};" \
      | tr -d '[:space:]')"
    if [ "${LEFT}" = "0" ]; then
      break
    fi
    sleep 1
  done
  if [ "${LEFT}" = "0" ]; then
    ok "kill 之后那个连接确实没了"
  else
    fail "kill 之后连接还在(id=${SLEEP_ID})"
  fi
fi
wait "${SLEEPER}" 2>/dev/null || true

assert_fails "kill 一个不存在的连接要报错" \
  'Unknown thread id|没能终止' kill 999999

step "kill —— PostgreSQL"
psql_exec -c "SELECT pg_sleep(60);" &
PG_SLEEPER=$!
PG_PID=""
for i in $(seq 1 10); do
  PG_PID="$(psql_exec -t -A -c \
    "select pid from pg_stat_activity where query like '%pg_sleep%' and pid <> pg_backend_pid();" \
    | tr -d '[:space:]')"
  if [ -n "${PG_PID}" ]; then
    break
  fi
  sleep 1
done
if [ -z "${PG_PID}" ]; then
  fail "找不到可以用来测试 kill 的 PostgreSQL 连接"
else
  assert "kill 支持 PostgreSQL 数据源" '"ok"[[:space:]]*:[[:space:]]*true' kill --ds pg "${PG_PID}"
fi
wait "${PG_SLEEPER}" 2>/dev/null || true

step "bcrypt —— 密码加密"
assert "bcrypt 输出 \$2a\$ 哈希" '^\$2a\$[0-9]{2}\$[./A-Za-z0-9]{53}$' bcrypt -p "e2e-secret"

step "schema-diff —— 对比两个 schema"
assert "schema-diff 能看出只在源库的表" "CREATE TABLE \`${TABLE_A}\`" \
  schema-diff -S default -T target --source "${SCHEMA_A}" --target "${SCHEMA_B}"
assert "schema-diff --drop 能看出只在目标库的表" "DROP TABLE \`${TABLE_B}\`" \
  schema-diff -S default -T target --source "${SCHEMA_A}" --target "${SCHEMA_B}" --drop

step "schema-diff —— PostgreSQL 上的表级比对"
assert "schema-diff 在 PostgreSQL 上能看出只在源 schema 的表" "CREATE TABLE \"${PG_SCHEMA}\"\.\"${PG_TABLE}\"" \
  schema-diff -S pg -T pg --source "${PG_SCHEMA}" --target "${PG_SCHEMA_B}"
assert "schema-diff 在 PostgreSQL 上 --drop 能看出只在目标 schema 的表" \
  "DROP TABLE \"${PG_SCHEMA_B}\"\.\"pg_e2e_item\"" \
  schema-diff -S pg -T pg --source "${PG_SCHEMA}" --target "${PG_SCHEMA_B}" --drop
assert "schema-diff 在 PostgreSQL 上能看出多出来的字段" "DROP COLUMN \"extra_col\"" \
  schema-diff -S pg -T pg --source "${PG_SCHEMA}" --target "${PG_SCHEMA_B}"
assert "schema-diff 在 PostgreSQL 上能看出少掉的字段" "ADD COLUMN \"extra_col2\"" \
  schema-diff -S pg -T pg --source "${PG_SCHEMA}" --target "${PG_SCHEMA_B}"
assert "schema-diff 在 PostgreSQL 上能看出类型不一样的字段" "ALTER COLUMN \"note\" TYPE" \
  schema-diff -S pg -T pg --source "${PG_SCHEMA}" --target "${PG_SCHEMA_B}"

step "schema-to-doris —— 转成 Doris 建表语句"
assert "schema-to-doris 能生成 OLAP 表" "ENGINE=OLAP" \
  schema-to-doris -S default --source "${SCHEMA_A}" -t olap
assert "schema-to-doris 能生成 JDBC CATALOG" "CREATE CATALOG" \
  schema-to-doris -S default --source "${SCHEMA_A}" -t jdbc_catalog

step "PostgreSQL 上没有等价实现的命令 —— 给出明确提示"
assert_fails "schema-diff 比视图时明确提示只支持 MySQL" \
  'schema-diff --type view 目前只支持 MySQL' schema-diff -S pg -T pg --type view
assert_fails "schema-to-doris 在 PostgreSQL 上明确提示只支持 MySQL" \
  'schema-to-doris 目前只支持 MySQL' schema-to-doris -S pg

step "数据源名不存在 —— 给可读提示，而不是 solon 内部的空指针"
assert_fails "db 遇到不存在的数据源要报错" \
  '找不到数据源' db --ds nosuch
assert_fails "process 遇到不存在的数据源要报错" \
  '找不到数据源' process --ds nosuch
assert_fails "schema-diff 遇到不存在的数据源要报错" \
  '找不到数据源' schema-diff -S nosuch -T default --source "${SCHEMA_A}" --target "${SCHEMA_B}"

# --------------------------------------------------------------------------
printf '\n'
if [ "${FAILED}" -eq 0 ]; then
  echo "e2e PASSED: ${BIN}"
  exit 0
fi
echo "e2e FAILED: ${BIN}"
exit 1
