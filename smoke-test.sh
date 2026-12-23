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
#   2. classpath 资源缺失 —— app.yml(决定 appName，进而决定 config.yaml 的位置)
#      和 templates/*.tpl(freemarker 模板)。漏了就会找不到配置/模板。
#
# 用法:
#   ./smoke-test.sh <可执行文件> [期望版本号]
#
# 环境变量:
#   DBOPS_HOME         覆盖"用户主目录"，决定 config.yaml 落在哪
#                      （应用读的是 <user.home>/.dbops/config.yaml）
#   DBOPS_JDBC_URL     给了就跑第二阶段：连真实数据库跑一遍端到端
#   DBOPS_DB_USER      第二阶段的数据库账号（默认 root）
#   DBOPS_DB_PASSWORD  第二阶段的数据库密码（默认 root）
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
CONFIG_DIR="${APP_HOME}/.dbops"
CONFIG_FILE="${CONFIG_DIR}/config.yaml"
# 导出去，方便把 jar 包成"可执行文件"来本地验证这个脚本
export APP_HOME

WORK_DIR="$(mktemp -d)"
BACKUP_FILE=""

FAILED=0
STEP_FAILED=0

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
MISSING_METADATA_RE="ClassNotFoundException|NoClassDefFoundError|NoSuchMethodException|MissingReflectionRegistrationError|UnsupportedFeatureError|Reflection registration failed|TemplateNotFoundException"

# ---------------------------------------------------------------- 阶段 0
step "sanity"
if "${BIN}" --help >/dev/null 2>&1; then
  ok "binary is executable and starts up"
else
  fail "binary cannot even print --help"
  echo "--- smoke test aborted: the binary does not start at all ---"
  exit 1
fi

# ---------------------------------------------------------------- 阶段 1
step "version"
ver="$("${BIN}" version | tr -d '[:space:]')"
if [ -n "${EXPECT_VERSION}" ] && [ "${ver}" != "${EXPECT_VERSION}" ]; then
  fail "version mismatch: got=${ver} want=${EXPECT_VERSION}"
else
  ok "version = ${ver}"
fi

step "help of every subcommand"
for c in db tables exec variables info process wood bcrypt schema-diff schema-to-doris version; do
  if ! "${BIN}" "${c}" --help >/dev/null 2>&1; then
    fail "\`${c} --help\` failed"
  fi
done
if [ "${STEP_FAILED}" -eq 0 ]; then
  ok "top-level + 10 subcommands print help"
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
expect_reflection_ok "db" "${BIN}" db
expect_reflection_ok "exec" "${BIN}" exec -s "select 1"

# wood 先加载 freemarker 模板(在连库之前)，再连库。
# 所以这里能同时验证 templates/*.tpl 进了镜像
expect_reflection_ok "wood" "${BIN}" wood -D "${WORK_DIR}/wood"

# ---------------------------------------------------------------- 阶段 3
if [ -z "${DBOPS_JDBC_URL}" ]; then
  step "end-to-end against a real database"
  echo "  [skip] DBOPS_JDBC_URL not set"
else
  step "end-to-end against a real database"

  DB_USER="${DBOPS_DB_USER:-root}"
  DB_PASSWORD="${DBOPS_DB_PASSWORD:-root}"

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
      jdbcUrl: ${DBOPS_JDBC_URL}
      driverClassName: com.mysql.cj.jdbc.Driver
      username: ${DB_USER}
      password: ${DB_PASSWORD}
YAML

  if out="$("${BIN}" exec -s "select 1" 2>&1)"; then
    ok "exec: ${out}"
  else
    fail "exec failed against the real database:"
    echo "${out}" | tail -15
  fi

  if out="$("${BIN}" db 2>&1)"; then
    ok "db returned ${#out} bytes of schema list"
  else
    fail "db failed against the real database:"
    echo "${out}" | tail -15
  fi

  if out="$("${BIN}" tables 2>&1)"; then
    ok "tables returned ${#out} bytes of table list"
  else
    fail "tables failed against the real database:"
    echo "${out}" | tail -15
  fi

  # wood 要用真实表结构生成代码，顺带验证 freemarker 模板在镜像里能用
  if out="$("${BIN}" wood -D "${WORK_DIR}/wood" 2>&1)"; then
    if find "${WORK_DIR}/wood" -name '*.java' -print -quit | grep -q .; then
      ok "wood generated java sources from the embedded templates"
    else
      fail "wood succeeded but generated no .java file"
    fi
  else
    fail "wood failed against the real database:"
    echo "${out}" | tail -15
  fi
fi

# ---------------------------------------------------------------- 收尾
printf '\n'
if [ "${FAILED}" -eq 0 ]; then
  echo "smoke test PASSED: ${BIN}"
  exit 0
fi
echo "smoke test FAILED: ${BIN}"
exit 1
