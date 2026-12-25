package com.dyrnq.dbops.dialect;

import com.dyrnq.dbops.Constants;
import com.dyrnq.dbops.utils.Rows;
import com.dyrnq.dbops.utils.Values;
import java.sql.SQLException;
import java.util.ArrayList;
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

    @Override
    public Map<String, Object> describe(SqlUtils sqlUtils, String schema, String table) throws SQLException {
        String db = schema == null || schema.isBlank() ? currentDatabase(sqlUtils) : schema;
        if (db == null || db.isBlank()) {
            throw new SQLException("当前连接没有选中数据库:请在连接串里指定库名,或者用 --schema 指定");
        }

        List<Map> rows = Rows.orEmpty(sqlUtils.sql(
                        "SELECT COLUMN_NAME, COLUMN_TYPE, IS_NULLABLE, COLUMN_DEFAULT, EXTRA, COLUMN_KEY, COLUMN_COMMENT "
                                + "FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? ORDER BY ORDINAL_POSITION",
                        db,
                        table)
                .queryRowList(Map.class));

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("table", table);
        result.put("schema", db);
        result.put("columns", mysqlColumns(rows));
        // 表不存在的话,后面 SHOW INDEX 会直接抛异常;这里先把空索引给出来,
        // 让调用方能给出"表不存在"的提示,而不是一句 SQL 错误
        result.put("indexes", rows.isEmpty() ? new ArrayList<>() : mysqlIndexes(sqlUtils, db, table));
        return result;
    }

    @Override
    public String ddl(SqlUtils sqlUtils, String schema, String table) throws SQLException {
        String db = schema == null || schema.isBlank() ? currentDatabase(sqlUtils) : schema;
        if (db == null || db.isBlank()) {
            throw new SQLException("当前连接没有选中数据库:请在连接串里指定库名,或者用 --schema 指定");
        }
        List<String> rows;
        try {
            rows = Rows.orEmpty(sqlUtils.sql("SHOW CREATE TABLE " + quoted(db) + "." + quoted(table))
                    .queryRowList(String.class));
        } catch (SQLException e) {
            // 1146 = ER_NO_SUCH_TABLE,表不存在;其余错误原样抛出去
            if (e.getErrorCode() == 1146) {
                throw new SQLException("表 " + db + "." + table + " 不存在", e);
            }
            throw e;
        }
        if (rows.isEmpty()) {
            throw new SQLException("表 " + db + "." + table + " 不存在,或者没有权限查看它的建表语句");
        }
        ONode o = ONode.ofJson(rows.get(0));
        String ddl = o.get("Create Table").getString();
        return ddl == null ? "" : ddl;
    }

    /** information_schema 的字段行,统一成和 PG 一样的形状 */
    private List<Map<String, Object>> mysqlColumns(List<Map> rows) {
        List<Map<String, Object>> list = new ArrayList<>();
        for (Map row : rows) {
            Map<String, Object> col = new LinkedHashMap<>();
            col.put("name", Values.cell(row, "COLUMN_NAME"));
            col.put("type", Values.cell(row, "COLUMN_TYPE"));
            col.put("nullable", Values.cell(row, "IS_NULLABLE"));
            col.put("default", Values.cell(row, "COLUMN_DEFAULT"));
            col.put("extra", Values.cell(row, "EXTRA"));
            col.put("key", Values.cell(row, "COLUMN_KEY"));
            col.put("comment", Values.cell(row, "COLUMN_COMMENT"));
            list.add(col);
        }
        return list;
    }

    /** SHOW INDEX 一行一个索引的列,这里按索引名合并成一行一个索引 */
    private List<Map<String, Object>> mysqlIndexes(SqlUtils sqlUtils, String db, String table) throws SQLException {
        List<Map> rows = Rows.orEmpty(sqlUtils.sql("SHOW INDEX FROM " + quoted(db) + "." + quoted(table))
                .queryRowList(Map.class));

        Map<String, Map<String, Object>> indexes = new LinkedHashMap<>();
        Map<String, List<String>> columns = new LinkedHashMap<>();
        for (Map row : rows) {
            String name = Values.cellStr(row, "Key_name");
            if (name == null) {
                continue;
            }
            Map<String, Object> index = indexes.get(name);
            if (index == null) {
                index = new LinkedHashMap<>();
                index.put("name", name);
                // Non_unique = 0 表示唯一索引
                index.put("unique", !Values.bool(Values.cell(row, "Non_unique")));
                index.put("primary", "PRIMARY".equalsIgnoreCase(name));
                index.put("type", Values.cell(row, "Index_type"));
                index.put("definition", null);
                index.put("comment", Values.cell(row, "Index_comment"));
                indexes.put(name, index);
                columns.put(name, new ArrayList<>());
            }
            // 函数索引的 Column_name 是空的,这时候留个占位,免得列数对不上
            String column = Values.cellStr(row, "Column_name");
            columns.get(name).add(column == null ? "(expression)" : column);
        }

        List<Map<String, Object>> list = new ArrayList<>();
        for (Map.Entry<String, Map<String, Object>> entry : indexes.entrySet()) {
            Map<String, Object> index = entry.getValue();
            index.put("columns", columns.get(entry.getKey()));
            list.add(index);
        }
        return list;
    }

    /** 当前连接选中的库 */
    private String currentDatabase(SqlUtils sqlUtils) throws SQLException {
        Object value = sqlUtils.sql("select database()").queryValue();
        return value == null ? null : String.valueOf(value);
    }

    /**
     * 标识符加反引号。
     *
     * <p>SHOW CREATE TABLE / SHOW INDEX 里的库名表名没法用占位符,只能自己拼,
     * 所以名字里的反引号要转义掉,免得表名里带个反引号就把语句拆散了。
     */
    private String quoted(String ident) {
        return "`" + (ident == null ? "" : ident.replace("`", "``")) + "`";
    }
}
