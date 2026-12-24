# dbops

Inspired by [dbhub](https://github.com/yeqown/dbhub).

## config

```bash
cat > ~/.dbops/config.yaml<<EOF
solon:
  dataSources:
    default!:
      class: com.zaxxer.hikari.HikariDataSource
      jdbcUrl: jdbc:mysql://192.168.76.30:13306/example?characterEncoding=utf-8&useSSL=false&autoReconnect=true&allowPublicKeyRetrieval=true
      driverClassName: com.mysql.cj.jdbc.Driver
      username: root
      password: 123456
EOF
```

配置里的数据源名对应命令行的 `--ds`（默认 `default`）。名字写错、或者配置文件根本没建时，
不会抛框架内部的空指针，而是一句能看懂的提示：配置文件在哪、里面配了哪些数据源。

## database support

MySQL 和 PostgreSQL 都能用。方言差异收在 `com.dyrnq.dbops.dialect` 里，
按数据源实际的数据库类型自动选实现：

| 子命令 | MySQL | PostgreSQL | 说明 |
| --- | --- | --- | --- |
| `exec` | ✅ | ✅ | 透传 SQL |
| `db` | ✅ | ✅ | `information_schema.SCHEMATA` |
| `tables` | ✅ | ✅ | PG 用 `information_schema.tables` + `current_schema()` |
| `variables` | ✅ | ✅ | PG 用 `pg_settings` |
| `info` | ✅ | ✅ | PG 用 `version()` / `current_database()` / `SHOW TIME ZONE` 等 |
| `process` | ✅ | ✅ | PG 用 `pg_stat_activity`，列名对齐 `SHOW PROCESSLIST` |
| `bcrypt` | ✅ | ✅ | 与数据库无关 |
| `version` | ✅ | ✅ | 与数据库无关 |
| `schema-diff` | ✅ | ❌ | 依赖 `SHOW CREATE TABLE`，PG 没有等价实现 |
| `schema-to-doris` | ✅ | ❌ | 同上 |

PG 上跑 `schema-diff` / `schema-to-doris` 会明确报“只支持 MySQL”，而不是抛一堆看不懂的 SQL 错误。

配置 PostgreSQL 数据源：

```yaml
solon:
  dataSources:
    pg:
      class: com.zaxxer.hikari.HikariDataSource
      jdbcUrl: jdbc:postgresql://127.0.0.1:5432/postgres
      driverClassName: org.postgresql.Driver
      username: postgres
      password: 123456
```

## usage showcase

### exec

```bash
java -jar target/dbops.jar exec --sql "SHOW BINARY LOGS" | jq
java -jar target/dbops.jar exec --sql "SHOW BINARY LOGS" | jq -r '.[].Log_name'
java -jar target/dbops.jar exec --sql "SHOW VARIABLES LIKE 'log_%';" | jq
java -jar target/dbops.jar exec --sql "SHOW VARIABLES LIKE '%innodb_log%';" | jq
java -jar target/dbops.jar exec --sql "SHOW MASTER STATUS;" | jq
java -jar target/dbops.jar exec --sql "SHOW GLOBAL STATUS LIKE '%Connections%';" | jq
java -jar target/dbops.jar exec --sql "SHOW GLOBAL STATUS LIKE '%Queries%';" | jq
java -jar target/dbops.jar exec --sql "SHOW GLOBAL STATUS LIKE '%Uptime%';" | jq
java -jar target/dbops.jar exec --sql "SHOW GLOBAL STATUS;" | jq
java -jar target/dbops.jar exec -A --sql "SELECT * FROM information_schema.SCHEMATA;" | jq -r '.[].SCHEMA_NAME'
java -jar target/dbops.jar exec -A --sql "SELECT * FROM information_schema.tables WHERE TABLE_SCHEMA = 'example';" | jq -r ".[].TABLE_NAME"
java -jar target/dbops.jar exec --sql "SHOW VARIABLES LIKE '%password%';" | jq
java -jar target/dbops.jar exec --sql "SHOW SLAVES;" | jq
java -jar target/dbops.jar exec --sql "SHOW VARIABLES LIKE '%gtid%';" | jq
java -jar target/dbops.jar exec --sql "SHOW CREATE TABLE example.hello;" | jq -r '."Create Table"'
```
### schema-diff

```bash
java -jar target/dbops.jar schema-diff --source-schema example --target-schema test --type table
```

### schema-to-doris

```bash
java -jar target/dbops.jar schema-to-doris --source-schema example --target-schema testdb --type olap
```

## development

### build

```bash
./build.sh            # jar; the version in pom.xml is synced into Constants.java first
./sync-version.sh     # only sync the version
```

### native image

Requires GraalVM (JDK 25+). GraalVM only ships the reachability-metadata schema from 25 on, and
the official metadata repository the build pulls in uses schema v1.2.0 -- with an older GraalVM the
build stops with "provides a reachability-metadata schema, but your GraalVM installation does not".

```bash
mvn -P native clean native:compile    # -> target/dbops (target/dbops.exe on Windows)
```

The reflection that solon-aot cannot infer on its own is registered by hand in
`src/main/java/com/dyrnq/dbops/aot/DbopsRuntimeNativeRegistrar.java`:

- the datasource implementation class and the JDBC driver, both of which are loaded by
  `Class.forName` at runtime
- the picocli subcommands -- picocli creates them reflectively and fills their `@Option` fields
  through `Field.get/set`, so the constructors and the fields have to be in the image

### test

```bash
./smoke-test.sh target/dbops       # no database needed: the binary starts and the reflection
                                   # metadata is complete
./smoke-test.sh target/dbops.jar   # the same checks against the jar
./e2e-test.sh target/dbops.jar     # spins up real MySQL/PostgreSQL containers and walks
                                   # through every subcommand
```

`e2e-test.sh` starts the database containers, creates the fixtures and writes `~/.dbops/config.yaml`
on its own; it puts your original config back and removes the containers when it is done.
`E2E_VERBOSE=1` additionally prints the raw output of every command it runs.
`E2E_DB_MODE=local` makes it use MySQL/PostgreSQL that already run on the machine instead of
starting containers -- that is what the macOS CI leg does, see `macos-db-setup.sh`.

The `E2E` workflow runs the jar and the native image on every push. The native image is built
per platform, since `native-image` cannot cross-compile:

| platform | native binary | test |
| --- | --- | --- |
| Linux x64 | `target/dbops` | `e2e-test.sh` (MySQL + PostgreSQL containers) |
| Linux arm64 | `target/dbops` | `e2e-test.sh` (MySQL + PostgreSQL containers) |
| macOS arm64 | `target/dbops` | `e2e-test.sh` (MySQL + PostgreSQL installed by Homebrew -- the macOS runner image has no Docker) |
| Windows x64 | `target/dbops.exe` | `smoke-test.sh` only -- the Docker on a Windows runner runs Windows containers, so there are no MySQL/PostgreSQL images to start |

`native-image` cannot cross-compile, so each architecture is built on a runner of that
architecture: `ubuntu-24.04-arm` for Linux arm64, `macos-15` for macOS arm64.

GitHub hands out macOS arm64 runners unevenly, and a job that never gets one fails after 15
minutes with "not acquired by Runner of type hosted" -- that is a platform capacity problem,
not a code problem. The macOS leg therefore does not fail a push; the nightly scheduled run
requires it to pass.
