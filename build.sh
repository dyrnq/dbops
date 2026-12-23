#!/usr/bin/env bash
set -Eeo pipefail

./sync-version.sh

mvn clean package -Dmaven.test.skip=true --file pom.xml
