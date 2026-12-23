package com.dyrnq.dbops.dialect;

import com.dyrnq.dbops.Constants;
import java.sql.SQLException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.noear.solon.data.sql.SqlUtils;

/**
 * PostgreSQL 方言。
 *
 * <p>把 MySQL 专有的写法换成 PG 里语义等价的:
 *
 * <ul>
 *   <li>{@code DATABASE()} —— PG 里当前所在的 schema 是 {@code current_schema()},
 *       当前连着的 database 是 {@code current_database()}</li>
 *   <li>{@code SHOW VARIABLES} —— PG 是 {@code pg_settings},同样是"参数名 -> 参数值"</li>
 *   <li>{@code SHOW PROCESSLIST} —— PG 是 {@code pg_stat_activity},
 *       列名对齐成 MySQL 的 Id/User/Host/db/State/Info/Time</li>
 *   <li>{@code SELECT @@time_zone} —— PG 是 {@code SHOW TIME ZONE}</li>
 *   <li>{@code SHOW DATABASES} —— PG 是 {@code pg_database} 去掉模板库</li>
 *   <li>字符集 / 排序规则 —— PG 是 {@code pg_database.encoding} 和 {@code datcollate}</li>
 * </ul>
 *
 * @author dyrnq
 */
public class PostgreSqlDialect implements Dialect {

    @Override
    public String name() {
        return "PostgreSQL";
    }

    @Override
    public List<Map> tables(SqlUtils sqlUtils) throws SQLException {
        return sqlUtils.sql("SELECT * FROM information_schema.tables WHERE table_schema = current_schema();")
                .queryRowList(Map.class);
    }

    @Override
    public Map<String, String> variables(SqlUtils sqlUtils) throws SQLException {
        Map<String, String> map = new LinkedHashMap<>();
        for (Map row : sqlUtils.sql("SELECT name, setting FROM pg_settings").queryRowList(Map.class)) {
            Object name = row.get("name");
            Object setting = row.get("setting");
            map.put(name == null ? "" : name.toString(), setting == null ? "" : setting.toString());
        }
        return map;
    }

    @Override
    public Map<String, Object> info(SqlUtils sqlUtils, boolean withVars) throws SQLException {
        Map<String, Object> objectMap = new LinkedHashMap<>();
        objectMap.put("java_version", System.getProperty("java.version"));
        objectMap.put("jvm_version", System.getProperty("java.version"));
        objectMap.put("version", sqlUtils.sql("SELECT version();").queryValue());
        objectMap.put("client", Constants.VERSION);
        objectMap.put("dataSource", sqlUtils.getDataSource());
        objectMap.put("now", sqlUtils.sql("SELECT now()").queryValue());
        objectMap.put("time_zone", sqlUtils.sql("SHOW TIME ZONE;").queryValue());
        objectMap.put("user", sqlUtils.sql("SELECT current_user;").queryValue());
        objectMap.put("database", sqlUtils.sql("SELECT current_database();").queryValue());
        objectMap.put(
                "DEFAULT_CHARACTER_SET_NAME",
                sqlUtils.sql(
                                "SELECT pg_encoding_to_char(encoding) FROM pg_database WHERE datname = current_database();")
                        .queryValue());
        objectMap.put(
                "DEFAULT_COLLATION_NAME",
                sqlUtils.sql("SELECT datcollate FROM pg_database WHERE datname = current_database();")
                        .queryValue());
        objectMap.put(
                "databases",
                sqlUtils.sql("SELECT datname FROM pg_database WHERE datistemplate = false ORDER BY datname;")
                        .queryValueList());

        if (withVars) {
            objectMap.put("vars", variables(sqlUtils));
        }
        return objectMap;
    }

    @Override
    public List<Map> processes(SqlUtils sqlUtils, boolean full) throws SQLException {
        // 列名对齐 MySQL 的 SHOW PROCESSLIST,输出结构保持一致
        // backend_type = 'client backend' 只留真正的客户端连接,
        // 把 walwriter/checkpointer 这类后台进程滤掉,语义上和 SHOW PROCESSLIST 一样
        String info = full ? "query" : "left(query, 120)";
        String sql = "SELECT pid AS \"Id\", "
                + "usename AS \"User\", "
                + "coalesce(client_addr::text, 'local') AS \"Host\", "
                + "datname AS \"db\", "
                + "state AS \"State\", "
                + info + " AS \"Info\", "
                + "coalesce(extract(epoch from (now() - query_start))::int, 0) AS \"Time\" "
                + "FROM pg_stat_activity WHERE backend_type = 'client backend';";
        return sqlUtils.sql(sql).queryRowList(Map.class);
    }

    @Override
    public boolean supportsSchemaDdl() {
        // PG 没有 SHOW CREATE TABLE,DDL 得从 information_schema 自己拼,先不支持
        return false;
    }
}
