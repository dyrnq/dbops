#!/usr/bin/env bash
#
# native 可执行文件的冒烟测试
#
# 在构建 native 镜像的那台机器上直接把它跑起来，验证"镜像真的能用"，
# 而不是只验证"文件生成了"。
#
# native-image 最容易翻车的两个点，这里都覆盖到：
#
#   1. 反射元数据缺失 —— Solon 插件、solon.dataSources.<name>.class 指定的
#      数据源实现类、driverClassName 指定的 JDBC 驱动，全是 Class.forName
#      反射加载的，静态分析看不到，必须靠 solon-aot 采集 + RuntimeNativeRegistrar
#      手工登记。漏了就会在运行期炸 ClassNotFoundException / NoSuchMethodException。
#
#   2. classpath 资源缺失 —— app.yml(决定 appName，进而决定 config.yaml 的位置)。
#      漏了就会找不到配置。
#
# 用法:
#   ./smoke-test.sh <可执行文件> [期望版本号]
#
# 不需要数据库，所以任何平台都能跑。
# 要逐个子命令对着真实库做端到端验证，用 e2e-test.sh。
#
# 环境变量:
#   DBOPS_HOME         覆盖"用户主目录"，决定 config.yaml 落在哪
#                      （应用读的是 <user.home>/.dbops/config.yaml）
#
set -Eeo pipefail

BIN="${1:-}"
EXPECT_VERSION="${2:-}"

if [ -z "${BIN}" ]; then
  echo "usage: $0 <binary> [expected-version]" >&2
  exit 2
fi
if [ ! -e "${BIN}" ]; then
  echo "binary not found: ${BIN}" >&2
  exit 2
fi

APP_HOME="${DBOPS_HOME:-${HOME}}"
# Windows 上 native 镜像按 USERPROFILE(Windows 路径)去找 <user.home>/.dbops/config.yaml，
# 而 Git Bash 里的 $HOME 是 POSIX 路径(/c/Users/xxx)——两者指向同一个目录，但拼写不同，
# 写文件要用 POSIX 路径，交给 JVM/native 的 user.home 要用 Windows 路径。
JAVA_HOME_DIR="${APP_HOME}"
if [ -z "${DBOPS_HOME:-}" ] && [ -n "${USERPROFILE:-}" ] && command -v cygpath >/dev/null 2>&1; then
  APP_HOME="$(cygpath -u "${USERPROFILE}")"
  JAVA_HOME_DIR="$(cygpath -w "${USERPROFILE}")"
fi

CONFIG_DIR="${APP_HOME}/.dbops"
CONFIG_FILE="${CONFIG_DIR}/config.yaml"
# 导出去，方便把 jar 包成"可执行文件"来本地验证这个脚本
export APP_HOME

WORK_DIR="$(mktemp -d)"
BACKUP_FILE=""

FAILED=0
STEP_FAILED=0

# jar 用 java -jar 跑,native 可执行文件直接跑
IS_JAR=false
case "${BIN}" in
  *.jar) IS_JAR=true ;;
esac

run_dbops() {
  if [ "${IS_JAR}" = "true" ]; then
    java -Duser.home="${JAVA_HOME_DIR}" -jar "${BIN}" "$@"
  else
    "${BIN}" "$@"
  fi
}

step() {
  STEP_FAILED=0
  printf '\n=== %s ===\n' "$*"
}
ok() { printf '  [ok]   %s\n' "$*"; }
fail() {
  printf '  [FAIL] %s\n' "$*"
  FAILED=1
  STEP_FAILED=1
}

cleanup() {
  # 把原来的 config.yaml 还回去，别把用户的配置搞坏了
  if [ -n "${BACKUP_FILE}" ] && [ -f "${BACKUP_FILE}" ]; then
    mkdir -p "${CONFIG_DIR}"
    cp "${BACKUP_FILE}" "${CONFIG_FILE}"
    rm -f "${BACKUP_FILE}"
  elif [ -f "${CONFIG_FILE}" ]; then
    rm -f "${CONFIG_FILE}"
  fi
  rm -rf "${WORK_DIR}"
}
trap cleanup EXIT

# native-image 缺元数据时的典型报错，出现任何一个都说明元数据没登记全
MISSING_METADATA_RE="ClassNotFoundException|NoClassDefFoundError|NoSuchMethodException|MissingReflectionRegistrationError|UnsupportedFeatureError|Reflection registration failed"

# ---------------------------------------------------------------- 阶段 0
step "sanity"
if run_dbops --help >/dev/null 2>&1; then
  ok "binary is executable and starts up"
else
  fail "binary cannot even print --help"
  echo "--- smoke test aborted: the binary does not start at all ---"
  exit 1
fi

# ---------------------------------------------------------------- 阶段 1
step "version"
ver="$(run_dbops version | tr -d '[:space:]')"
if [ -n "${EXPECT_VERSION}" ] && [ "${ver}" != "${EXPECT_VERSION}" ]; then
  fail "version mismatch: got=${ver} want=${EXPECT_VERSION}"
else
  ok "version = ${ver}"
fi

step "help of every subcommand"
SUBCOMMANDS="db tables exec variables info process bcrypt schema-diff schema-to-doris version kill explain desc ddl"
for c in ${SUBCOMMANDS}; do
  if ! run_dbops "${c}" --help >/dev/null 2>&1; then
    fail "\`${c} --help\` failed"
  fi
done
if [ "${STEP_FAILED}" -eq 0 ]; then
  ok "top-level + $(echo ${SUBCOMMANDS} | wc -w) subcommands print help"
fi

# ---------------------------------------------------------------- 阶段 2
step "config-driven reflection (datasource class / JDBC driver)"
mkdir -p "${CONFIG_DIR}"
if [ -f "${CONFIG_FILE}" ]; then
  BACKUP_FILE="$(mktemp)"
  cp "${CONFIG_FILE}" "${BACKUP_FILE}"
fi

# 故意指向一个没人监听的端口：
#   - 如果数据源实现类 / JDBC 驱动的反射元数据齐了，会走到"连不上"这一步
#   - 如果元数据漏了，会直接 ClassNotFoundException / NoSuchMethodException
# 两者可以据此区分开
#
# 顺带把控制台日志打开：app.yml 里默认是关的，而数据源是在 Solon 启动期构建的，
# 一旦反射元数据缺失，应用会启动失败并**一行错误都不打**（日志被丢掉了），
# 打开之后才能看到真正的原因。
cat > "${CONFIG_FILE}" <<'YAML'
solon:
  logging:
    appender:
      console:
        enable: true
        level: ERROR
  dataSources:
    default:
      class: com.zaxxer.hikari.HikariDataSource
      jdbcUrl: jdbc:mysql://127.0.0.1:1/nope
      driverClassName: com.mysql.cj.jdbc.Driver
      username: u
      password: p
YAML

# expect_reflection_ok <标签> <命令...>
# 期望：命令失败，但失败原因是"连不上数据库"而不是"反射/资源元数据缺失"
expect_reflection_ok() {
  local label="$1"
  shift
  local out rc
  if out="$("$@" 2>&1)"; then
    rc=0
  else
    rc=$?
  fi
  echo "${out}" | tail -3

  if [ "${rc}" -eq 0 ]; then
    fail "${label}: expected the command to fail, but it succeeded"
    return
  fi
  if echo "${out}" | grep -qE "${MISSING_METADATA_RE}"; then
    fail "${label}: native metadata is incomplete, the failure is a missing registration:"
    echo "${out}" | grep -nE "${MISSING_METADATA_RE}" | head -5
    return
  fi
  if ! echo "${out}" | grep -qE "Communications link failure|Connection refused|connect timed out"; then
    fail "${label}: expected a JDBC connection failure (proving reflection worked), got something else"
    return
  fi
  ok "${label}: reached the JDBC layer, failed to connect (as expected)"
}

# db / exec 会去连库
expect_reflection_ok "db" run_dbops db
expect_reflection_ok "exec" run_dbops exec -s "select 1"
expect_reflection_ok "explain" run_dbops explain -s "select 1"
expect_reflection_ok "desc" run_dbops desc some_table
expect_reflection_ok "ddl" run_dbops ddl some_table

# ---------------------------------------------------------------- 阶段 3
step "数据源名不存在 —— 给可读提示，而不是 solon 内部的空指针"
# 上面刚写的配置里只有 default 这一个数据源，所以 nosuch 一定找不到。
# solon 自己在这里不会报错，而是等到执行 SQL 时抛一个 "ds is null" 的空指针，
# 对使用者毫无意义；这里要的是一句能看懂的话。
out="$(run_dbops db --ds nosuch 2>&1)" && rc=0 || rc=$?
if [ "${rc}" -eq 0 ]; then
  fail "\`db --ds nosuch\` 本该失败，却返回了 0"
elif echo "${out}" | grep -qE "NullPointerException|ds is null"; then
  fail "找不到数据源时抛了空指针，应该给一句能看懂的提示:"
  echo "${out}" | head -5
elif ! echo "${out}" | grep -q "找不到数据源"; then
  fail "找不到数据源时没有给出提示:"
  echo "${out}" | head -5
else
  ok "找不到数据源时给出了可读提示"
  echo "${out}" | head -3 | sed 's/^/       /'
fi

# ---------------------------------------------------------------- 收尾
printf '\n'
if [ "${FAILED}" -eq 0 ]; then
  echo "smoke test PASSED: ${BIN}"
  exit 0
fi
echo "smoke test FAILED: ${BIN}"
exit 1
