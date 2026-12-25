package com.dyrnq.dbops.dialect;

import com.dyrnq.dbops.Constants;
import com.dyrnq.dbops.utils.Rows;
import java.sql.SQLException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.noear.snack4.ONode;
import org.noear.solon.data.sql.SqlUtils;

/**
 * MySQL 方言。
 *
 * @author dyrnq
 */
public class MySqlDialect implements Dialect {

    @Override
    public String name() {
        return "MySQL";
    }

    @Override
    public List<Map> tables(SqlUtils sqlUtils) throws SQLException {
        return Rows.orEmpty(sqlUtils.sql("SELECT * FROM information_schema.TABLES WHERE table_schema = DATABASE();")
                .queryRowList(Map.class));
    }

    @Override
    public Map<String, String> variables(SqlUtils sqlUtils, String like) throws SQLException {
        Map<String, String> map = new LinkedHashMap<>();
        // 带了过滤条件就让数据库自己筛,别把几百行都拉回来再扔
        String sql = like == null ? "show variables" : "show variables like ?";
        List<String> rows = like == null
                ? sqlUtils.sql(sql).queryRowList(String.class)
                : sqlUtils.sql(sql, like).queryRowList(String.class);
        for (String row : Rows.orEmpty(rows)) {
            ONode o = ONode.ofJson(row);
            map.put(o.get("Variable_name").getString(), o.get("Value").getString());
        }
        return map;
    }

    @Override
    public Map<String, Object> info(SqlUtils sqlUtils, boolean withVars) throws SQLException {
        Map<String, Object> objectMap = new LinkedHashMap<>();
        objectMap.put("java_version", System.getProperty("java.version"));
        objectMap.put("jvm_version", System.getProperty("java.version"));
        objectMap.put("version", sqlUtils.sql("select version();").queryValue());
        objectMap.put("client", Constants.VERSION);
        objectMap.put("dataSource", sqlUtils.getDataSource());
        objectMap.put("now", sqlUtils.sql("select now()").queryValue());
        objectMap.put("time_zone", sqlUtils.sql("SELECT @@time_zone;").queryValue());
        objectMap.put("user", sqlUtils.sql("select user()").queryValue());
        objectMap.put("database", sqlUtils.sql("select database()").queryValue());
        objectMap.put(
                "DEFAULT_CHARACTER_SET_NAME",
                sqlUtils.sql(
                                "SELECT DEFAULT_CHARACTER_SET_NAME FROM information_schema.SCHEMATA WHERE SCHEMA_NAME = DATABASE();")
                        .queryValue());
        objectMap.put(
                "DEFAULT_COLLATION_NAME",
                sqlUtils.sql(
                                "SELECT DEFAULT_COLLATION_NAME FROM information_schema.SCHEMATA WHERE SCHEMA_NAME = DATABASE();")
                        .queryValue());
        objectMap.put("databases", sqlUtils.sql("SHOW DATABASES;").queryValueList());

        if (withVars) {
            objectMap.put("vars", variables(sqlUtils, null));
        }
        return objectMap;
    }

    @Override
    public List<Map> processes(SqlUtils sqlUtils, boolean full) throws SQLException {
        String sql = full ? "SHOW FULL PROCESSLIST;" : "SHOW PROCESSLIST;";
        return sqlUtils.sql(sql).queryRowList(Map.class);
    }

    @Override
    public List<Map> explain(SqlUtils sqlUtils, String sql, boolean analyze) throws SQLException {
        if (analyze) {
            // EXPLAIN ANALYZE 是 8.0.18 才有的,低版本只会报一句看不懂的语法错
            // 注意:先收进 Object,直接 String.valueOf(queryValue()) 会被推断成 char[]
            Object raw = sqlUtils.sql("select version()").queryValue();
            String version = String.valueOf(raw);
            if (!supportsExplainAnalyze(version)) {
                throw new SQLException("EXPLAIN ANALYZE 需要 MySQL 8.0.18 以上，当前是 " + version);
            }
            // 出来的是一棵 TREE 文本树,不是一行行的执行计划
            return sqlUtils.sql("EXPLAIN ANALYZE " + sql).queryRowList(Map.class);
        }
        return sqlUtils.sql("EXPLAIN " + sql).queryRowList(Map.class);
    }

    @Override
    public Map<String, Object> kill(SqlUtils sqlUtils, long id, boolean statementOnly) throws SQLException {
        // KILL QUERY 只打断当前这条语句,连接留着;KILL CONNECTION 直接断连接
        String sql = statementOnly ? "KILL QUERY " : "KILL CONNECTION ";
        sqlUtils.sql(sql + id).update();

        Map<String, Object> result = new LinkedHashMap<>();
        // MySQL 的 KILL 成功时不带任何返回值,没抛异常就是成了
        result.put("ok", true);
        return result;
    }

    /** EXPLAIN ANALYZE 要 8.0.18 以上 */
    private boolean supportsExplainAnalyze(String version) {
        // version 形如 8.0.46 / 8.4.5 / 5.7.44-log
        String[] parts = version.split("[^0-9]+");
        try {
            int major = Integer.parseInt(parts[0]);
            int minor = parts.length > 1 ? Integer.parseInt(parts[1]) : 0;
            int patch = parts.length > 2 ? Integer.parseInt(parts[2]) : 0;
            if (major != 8) {
                return major > 8;
            }
            if (minor != 0) {
                return minor > 0;
            }
            return patch >= 18;
        } catch (NumberFormatException e) {
            // 认不出来就当支持,让数据库自己报错
            return true;
        }
    }

    @Override
    public boolean supportsSchemaDdl() {
        return true;
    }
}
