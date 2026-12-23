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
sed -i -E "s/(VERSION[[:space:]]*=[[:space:]]*)\"v[^\"]*\"/\1\"v${ver}\"/" src/main/java/com/dyrnq/dbops/Constants.java
if ! grep -qF "\"v${ver}\"" src/main/java/com/dyrnq/dbops/Constants.java; then
  echo "failed to sync version v${ver} into Constants.java" >&2
  exit 1
fi
