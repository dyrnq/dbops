#!/usr/bin/env bash
#
# 在 macOS runner 上装好并启动 MySQL / PostgreSQL，供 e2e-test.sh 用。
#
# 为什么不用容器：macOS 的 runner 镜像里没有 docker（也没有 Docker Desktop），
# 而 macOS 跑在虚拟机里，没有嵌套虚拟化，Colima / Lima 这类方案用不了。
# 只能装原生服务——版本和 Linux 腿的容器保持一致（mysql:8.4 / postgres:16）。
#
# 用法:
#   ./macos-db-setup.sh
#
# 环境变量:
#   MYSQL_FORMULA / PG_FORMULA   Homebrew formula，默认 mysql@8.4 / postgresql@16
#   MYSQL_PORT / PG_PORT         监听端口，默认 13399 / 15432（和 e2e-test.sh 对齐）
#   MYSQL_PASSWORD / PG_PASSWORD 密码，默认 root
#
set -Eeo pipefail

MYSQL_FORMULA="${MYSQL_FORMULA:-mysql@8.4}"
PG_FORMULA="${PG_FORMULA:-postgresql@16}"
MYSQL_PORT="${MYSQL_PORT:-13399}"
PG_PORT="${PG_PORT:-15432}"
MYSQL_PASSWORD="${MYSQL_PASSWORD:-root}"
PG_PASSWORD="${PG_PASSWORD:-root}"

# 装包的时候不做 auto-update，能省一两分钟
export HOMEBREW_NO_AUTO_UPDATE=1

step() { printf '\n=== %s ===\n' "$*"; }

step "brew install ${MYSQL_FORMULA} ${PG_FORMULA}"
brew install "${MYSQL_FORMULA}" "${PG_FORMULA}"

# ---------------------------------------------------------------- MySQL
MYSQL_PREFIX="$(brew --prefix "${MYSQL_FORMULA}")"
# 数据目录自己建、自己初始化：Homebrew 那个 mysql@8.4 的 post-install 也可能已经
# 初始化过 /opt/homebrew/var/mysql@8.4，但那时 root 的密码是随机生成的，接不上。
# 这里每次都用一个干净的目录，保证状态是确定的。
# 注意不能放在临时目录里——脚本退出时会清掉临时目录，而 mysqld 还得继续跑。
MYSQL_DATADIR="${DBOPS_MYSQL_DATADIR:-${PWD}/target/macos-mysql-data}"
MYSQL_SOCKET="${MYSQL_DATADIR}/mysql.sock"

step "初始化 MySQL 数据目录 ${MYSQL_DATADIR}"
if [ -n "${MYSQL_DATADIR}" ] && [ "${MYSQL_DATADIR}" != "/" ]; then
  rm -rf "${MYSQL_DATADIR}"
fi
mkdir -p "${MYSQL_DATADIR}"
# --initialize-insecure：root 先建出来且不带密码，下面再统一设成脚本用的密码
"${MYSQL_PREFIX}/bin/mysqld" --initialize-insecure \
  --basedir="${MYSQL_PREFIX}" --datadir="${MYSQL_DATADIR}"

step "启动 MySQL (:${MYSQL_PORT})"
"${MYSQL_PREFIX}/bin/mysqld" \
  --basedir="${MYSQL_PREFIX}" \
  --datadir="${MYSQL_DATADIR}" \
  --port="${MYSQL_PORT}" \
  --socket="${MYSQL_SOCKET}" \
  --mysqlx=0 \
  --pid-file="${MYSQL_DATADIR}/mysqld.pid" \
  > "${MYSQL_DATADIR}/mysqld.log" 2>&1 &

mysql_ready=0
for _ in $(seq 1 90); do
  if "${MYSQL_PREFIX}/bin/mysqladmin" --socket="${MYSQL_SOCKET}" -uroot ping --silent >/dev/null 2>&1; then
    mysql_ready=1
    break
  fi
  sleep 1
done
if [ "${mysql_ready}" -ne 1 ]; then
  echo "MySQL 没能在预期时间内就绪" >&2
  tail -30 "${MYSQL_DATADIR}/mysqld.log" >&2 || true
  exit 1
fi

# root@127.0.0.1 是 TCP 连过来时要匹配到的账号（MySQL 不做反向解析时，
# 127.0.0.1 不一定落到 root@localhost 上），单独建一个省事
"${MYSQL_PREFIX}/bin/mysql" --socket="${MYSQL_SOCKET}" -uroot -e "
ALTER USER 'root'@'localhost' IDENTIFIED BY '${MYSQL_PASSWORD}';
CREATE USER IF NOT EXISTS 'root'@'127.0.0.1' IDENTIFIED BY '${MYSQL_PASSWORD}';
GRANT ALL PRIVILEGES ON *.* TO 'root'@'127.0.0.1' WITH GRANT OPTION;
FLUSH PRIVILEGES;"

echo "MySQL 就绪：127.0.0.1:${MYSQL_PORT}"

# ---------------------------------------------------------------- PostgreSQL
PG_PREFIX="$(brew --prefix "${PG_FORMULA}")"
# brew install postgresql@16 一般已经 initdb 过了（超级用户是当前 OS 用户），
# 没有的话补一次
PG_DATADIR="$(brew --prefix)/var/${PG_FORMULA}"

step "启动 PostgreSQL (:${PG_PORT})"
if [ ! -f "${PG_DATADIR}/PG_VERSION" ]; then
  "${PG_PREFIX}/bin/initdb" -D "${PG_DATADIR}" -U "$(whoami)"
fi
"${PG_PREFIX}/bin/pg_ctl" -D "${PG_DATADIR}" \
  -o "-p ${PG_PORT}" \
  -l "${PG_DATADIR}/pg.log" \
  -w start

# initdb 建出来的超级用户是当前 OS 用户（runner），没有 postgres 这个角色，
# 脚本里用的是 postgres，所以补一个
"${PG_PREFIX}/bin/psql" -h 127.0.0.1 -p "${PG_PORT}" -d postgres -U "$(whoami)" -c "
DO \$\$ BEGIN
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'postgres') THEN
    CREATE ROLE postgres LOGIN SUPERUSER PASSWORD '${PG_PASSWORD}';
  ELSE
    ALTER ROLE postgres LOGIN SUPERUSER PASSWORD '${PG_PASSWORD}';
  END IF;
END \$\$;"

echo "PostgreSQL 就绪：127.0.0.1:${PG_PORT}"

printf '\n数据库准备完成\n'
