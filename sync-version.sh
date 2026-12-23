#!/usr/bin/env bash
#
# 把 pom.xml 的版本号同步到 Constants.java
#
# 跨平台（Windows 的 GitHub runner 也有 bash），只依赖 maven 自身的 help 插件，
# 不像原来那样需要下载第三方 xq 二进制。
#
set -Eeo pipefail

cd "$(dirname "$0")"

ver=$(mvn help:evaluate -Dexpression=project.version -q -DforceStdout --file pom.xml)
echo "ver=${ver}"
if [ -z "${ver}" ] || [ "${ver}" = "null" ]; then
  echo "failed to read /project/version from pom.xml" >&2
  exit 1
fi

# NOTE: the pattern must tolerate whitespace around "=" -- spotless formats it as `VERSION = "v1.1.9"`
#
# 不直接用 `sed -i`：GNU sed 的 `-i` 和 BSD sed(macOS)的 `-i` 语义不一样，
# BSD 上 `sed -i -E` 会把 "-E" 当成备份文件的后缀，扩展的正则开关就没了，
# 结果是替换不生效。这里改成写临时文件再替换回去，两边行为一致。
TMP_FILE="$(mktemp)"
trap 'rm -f "${TMP_FILE}"' EXIT
sed -E "s/(VERSION[[:space:]]*=[[:space:]]*)\"v[^\"]*\"/\1\"v${ver}\"/" \
  src/main/java/com/dyrnq/dbops/Constants.java > "${TMP_FILE}"
# 用 cat 覆盖而不是 mv:临时文件在 /tmp 下,mv 跨文件系统会换掉文件权限
cat "${TMP_FILE}" > src/main/java/com/dyrnq/dbops/Constants.java
trap - EXIT

if ! grep -qF "\"v${ver}\"" src/main/java/com/dyrnq/dbops/Constants.java; then
  echo "failed to sync version v${ver} into Constants.java" >&2
  exit 1
fi
