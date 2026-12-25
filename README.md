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
| `kill` | ✅ | ✅ | PG 用 `pg_terminate_backend` / `pg_cancel_backend` |
| `explain` | ✅ | ✅ | PG 用 `EXPLAIN (FORMAT JSON)` |
| `desc` | ✅ | ✅ | PG 用 `pg_attribute` / `pg_index` |
| `ddl` | ✅ | ✅ | MySQL 用 `SHOW CREATE TABLE`；PG 从 `pg_catalog` 反推 |
| `markdown` | ✅ | ✅ | 走方言层，两个库都能导 |
| `bcrypt` | ✅ | ✅ | 与数据库无关 |
| `version` | ✅ | ✅ | 与数据库无关 |
| `schema-diff` | ✅ | ✅ | 表级比对两个方言都支持；视图/存储过程等只有 MySQL |
| `schema-to-doris` | ✅ | ❌ | 要解析 MySQL 的建表语句，PG 没有等价实现 |

PG 上 `schema-diff` 能比表：只在源库的表给建表语句，只在目标库的表给删表语句，
两边的字段对不上给加字段/删字段/改字段的语句（PG 上是 `ALTER COLUMN` 那几条）。
视图、存储过程、函数、触发器、事件只有 MySQL 有 `SHOW CREATE` 的等价实现，
在 PG 上跑会明确说“只支持 MySQL”，而不是抛一堆看不懂的 SQL 错误。
`schema-to-doris` 同理，还是只有 MySQL 能用。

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
### variables

服务器参数有几百条，用 `--like` 按名字过滤（SQL `LIKE` 的写法：`%` 匹配任意长，`_` 匹配一个字符，大小写敏感）：

```bash
java -jar target/dbops.jar variables | jq
java -jar target/dbops.jar variables --like 'log_%' | jq
java -jar target/dbops.jar variables --like 'innodb_buffer_pool_size' | jq -r '.[]'
```

过滤是交给数据库做的（MySQL `SHOW VARIABLES LIKE`、PG `pg_settings ... WHERE name LIKE`），不是把全部拉回来再筛。

### schema-diff

```bash
java -jar target/dbops.jar schema-diff --source-schema example --target-schema test --type table
```

比的是两个 schema 的表：只在源库的表给建表语句，只在目标库的表给删表语句（要加 `--drop`），
两边都有的表比字段，给出加字段 / 删字段 / 改字段的语句。

```bash
# PostgreSQL 也一样
java -jar target/dbops.jar schema-diff -S pg --source-schema public --target-schema other
```

MySQL 上一条 `MODIFY COLUMN` 能把类型、可空、默认值、注释一起改掉；
PG 上没有这么一条语句，会拆成 `ALTER COLUMN ... TYPE` / `SET NOT NULL` / `SET DEFAULT`
和 `COMMENT ON COLUMN` 几条，只列真正有差的那几项。

### schema-to-doris

```bash
java -jar target/dbops.jar schema-to-doris --source-schema example --target-schema testdb --type olap
```

### kill

杀掉一个连接。连接 id 就是 `process` 列表里的那个 `Id`：

```bash
java -jar target/dbops.jar process | jq -r '.[] | "\(.Id)\t\(.Info)"'
java -jar target/dbops.jar kill 12345           # 断掉整个连接
java -jar target/dbops.jar kill --query 12345   # 只打断它正在跑的那条语句,连接留着
```

杀掉之前会先看一眼这个 id 是谁（用户、来源地址、在跑什么），一起输出在结果里。
需要 `PROCESS`（MySQL）或 `pg_signal_backend`（PG）之类的权限。

### explain

看一条 SQL 打算怎么跑：

```bash
java -jar target/dbops.jar explain --sql "SELECT * FROM t_user WHERE id = 1" | jq
java -jar target/dbops.jar explain --analyze --sql "SELECT * FROM t_user WHERE id = 1" | jq
```

`--analyze` 会**真的执行**这条语句，好拿到真实耗时和实际行数。
MySQL 上写操作会真的生效（PG 里则在事务里跑完回滚），所以拿不准就别加这个参数。

### desc

看一张表长什么样：字段、类型、能不能为空、默认值、主键／唯一／普通索引、注释。

```bash
java -jar target/dbops.jar desc t_user | jq
java -jar target/dbops.jar desc t_user | jq -r '.columns[] | "\(.name)\t\(.type)\t\(.nullable)\t\(.key)"'
java -jar target/dbops.jar desc --ds pg t_user | jq
```

`key` 的取值和 MySQL 一样：`PRI` 主键、`UNI` 唯一索引、`MUL` 普通索引、空串表示没索引。
`extra` 放的是自增那一套：MySQL 是 `AUTO_INCREMENT`，PG 是 `GENERATED BY DEFAULT AS IDENTITY`。
`charset` / `collation` 只有 MySQL 有，PG 上是空串。
最外层的 `comment` 是这张表自己的注释，不是字段的。

表不在当前库里时，用 `--schema` 指定（MySQL 里就是库名）：

```bash
java -jar target/dbops.jar desc --schema other_db t_user
```

### ddl

导出一张表的建表语句。输出是纯 SQL，不套 JSON，方便直接重定向成文件：

```bash
java -jar target/dbops.jar ddl t_user > init.sql
java -jar target/dbops.jar ddl --ds pg t_user
```

MySQL 上就是 `SHOW CREATE TABLE` 的原话。PG 上没有这个命令，建表语句是从
`pg_catalog` 反推的：字段用 `format_type` 给出的原始类型，主键／唯一／外键／检查约束
按 `pg_get_constraintdef` 原样带出来，表和字段的注释用 `COMMENT ON` 语句补上，
不是约束撑起来的索引单独用 `CREATE INDEX` 列在后面。

### markdown

把一个库导成 Markdown 文档：每张表一张字段表，字段的类型、可空、默认值、
主键／唯一／普通索引、注释都在里面。表下面还带一段索引（索引名、是否唯一、
包含哪些字段）。

```bash
java -jar target/dbops.jar markdown | tee schema.md   # 整个库
java -jar target/dbops.jar markdown -t "t_.*,order"   # 只挑匹上的表
java -jar target/dbops.jar markdown -l en              # 英文表头
java -jar target/dbops.jar markdown --ds pg --schema public
java -jar target/dbops.jar markdown -o schema.md      # 自己写文件
```

`-t` 是逗号分隔的几项，每一项当正则去匹配表名（不锚定，所以 `order` 能匹到
`t_order_sink`）。不给 `-t` 就是这个库的所有表。

默认输出到 stdout（和 `ddl` 一样，直接重定向成文件），`-o` 才自己写文件。

排版照着 `mysql_markdown` 那个工具来，但走的是方言层，所以 PostgreSQL 上也能用，
而且索引信息比它全。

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
