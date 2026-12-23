#!/usr/bin/env bash
set -Eeo pipefail


if ! /tmp/xq --version >/dev/null 2>&1; then
  curl -fSL# --retry 10 https://github.com/sibprogrammer/xq/releases/download/v1.2.5/xq_1.2.5_linux_amd64.tar.gz | tar -xvz -C /tmp
fi

ver=$(/tmp/xq -x /project/version < pom.xml)
echo "ver=${ver}"
if [ -z "${ver}" ]; then
  echo "failed to read /project/version from pom.xml" >&2
  exit 1
fi

# NOTE: the pattern must tolerate whitespace around "=" -- spotless formats it as `VERSION = "v1.1.9"`
sed -i -E "s/(VERSION[[:space:]]*=[[:space:]]*)\"v[^\"]*\"/\1\"v${ver}\"/" src/main/java/com/dyrnq/dbops/Constants.java
if ! grep -qF "\"v${ver}\"" src/main/java/com/dyrnq/dbops/Constants.java; then
  echo "failed to sync version v${ver} into Constants.java" >&2
  exit 1
fi

mvn clean package -Dmaven.test.skip=true --file pom.xml