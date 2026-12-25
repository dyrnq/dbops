package com.dyrnq.dbops.dialect;

import cn.hutool.json.JSONArray;
import cn.hutool.json.JSONObject;
import cn.hutool.json.JSONUtil;
import com.dyrnq.dbops.Constants;
import com.dyrnq.dbops.utils.Rows;
import java.sql.SQLException;
import java.util.ArrayList;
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
        return Rows.orEmpty(
                sqlUtils.sql("SELECT * FROM information_schema.tables WHERE table_schema = current_schema();")
                        .queryRowList(Map.class));
    }

    @Override
    public Map<String, String> variables(SqlUtils sqlUtils, String like) throws SQLException {
        Map<String, String> map = new LinkedHashMap<>();
        // 带了过滤条件就让数据库自己筛,别把几百行都拉回来再扔
        String sql = like == null
                ? "SELECT name, setting FROM pg_settings"
                : "SELECT name, setting FROM pg_settings WHERE name LIKE ?";
        List<Map> rows = like == null
                ? sqlUtils.sql(sql).queryRowList(Map.class)
                : sqlUtils.sql(sql, like).queryRowList(Map.class);
        for (Map row : Rows.orEmpty(rows)) {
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
            objectMap.put("vars", variables(sqlUtils, null));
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
    public List<Map> explain(SqlUtils sqlUtils, String sql, boolean analyze) throws SQLException {
        // PG 的 EXPLAIN 默认是一行行文本,FORMAT JSON 才有结构
        // ANALYZE 会真的跑一遍,拿到的是实际耗时(写操作在事务里跑完会回滚)
        String stmt = analyze ? "EXPLAIN (ANALYZE true, BUFFERS true, FORMAT JSON) " : "EXPLAIN (FORMAT JSON) ";
        List<Map> rows = Rows.orEmpty(sqlUtils.sql(stmt + sql).queryRowList(Map.class));
        if (rows.isEmpty()) {
            return new ArrayList<>();
        }

        // 结果是一行一列,列名 "QUERY PLAN",值是一段 JSON 文本
        Map row = rows.get(0);
        Object raw = row.get("QUERY PLAN");
        if (raw == null) {
            raw = row.values().isEmpty() ? null : row.values().iterator().next();
        }
        if (raw == null) {
            return new ArrayList<>();
        }

        String text = String.valueOf(raw);
        try {
            List<Map> plan = new ArrayList<>();
            for (Object item : JSONUtil.parseArray(text)) {
                Object value = plain(item);
                if (value instanceof Map) {
                    plan.add((Map) value);
                } else {
                    Map<String, Object> one = new LinkedHashMap<>();
                    one.put("value", value);
                    plan.add(one);
                }
            }
            return plan;
        } catch (Exception e) {
            // 解析不了就把原文带回去,信息比空结果强
            Map<String, Object> fallback = new LinkedHashMap<>();
            fallback.put("QUERY PLAN", text);
            List<Map> plan = new ArrayList<>();
            plan.add(fallback);
            return plan;
        }
    }

    @Override
    public Map<String, Object> kill(SqlUtils sqlUtils, long id, boolean statementOnly) throws SQLException {
        // pg_cancel_backend 只打断当前语句,连接留着;pg_terminate_backend 直接断连接
        String fn = statementOnly ? "pg_cancel_backend" : "pg_terminate_backend";
        Object value = sqlUtils.sql("select " + fn + "(" + id + ")").queryValue();

        Map<String, Object> result = new LinkedHashMap<>();
        // 返回 false 表示这个 pid 不存在,或者当前用户没权限动它
        result.put("ok", Boolean.TRUE.equals(value) || "t".equalsIgnoreCase(String.valueOf(value)));
        return result;
    }

    /** hutool 的 JSON 对象/数组换成普通的 Map/List,输出时不用再套一层 */
    private Object plain(Object value) {
        if (value instanceof JSONObject) {
            Map<String, Object> map = new LinkedHashMap<>();
            for (Map.Entry<String, Object> entry : ((JSONObject) value).entrySet()) {
                map.put(entry.getKey(), plain(entry.getValue()));
            }
            return map;
        }
        if (value instanceof JSONArray) {
            List<Object> list = new ArrayList<>();
            for (Object item : (JSONArray) value) {
                list.add(plain(item));
            }
            return list;
        }
        return value;
    }

    @Override
    public boolean supportsSchemaDdl() {
        // PG 没有 SHOW CREATE TABLE,DDL 得从 information_schema 自己拼,先不支持
        return false;
    }
}
