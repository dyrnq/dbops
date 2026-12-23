package com.dyrnq.dbops.dialect;

import com.dyrnq.dbops.Constants;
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
        return sqlUtils.sql("SELECT * FROM information_schema.TABLES WHERE table_schema = DATABASE();")
                .queryRowList(Map.class);
    }

    @Override
    public Map<String, String> variables(SqlUtils sqlUtils) throws SQLException {
        Map<String, String> map = new LinkedHashMap<>();
        for (String row : sqlUtils.sql("show variables").queryRowList(String.class)) {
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
            objectMap.put("vars", variables(sqlUtils));
        }
        return objectMap;
    }

    @Override
    public List<Map> processes(SqlUtils sqlUtils, boolean full) throws SQLException {
        String sql = full ? "SHOW FULL PROCESSLIST;" : "SHOW PROCESSLIST;";
        return sqlUtils.sql(sql).queryRowList(Map.class);
    }

    @Override
    public boolean supportsSchemaDdl() {
        return true;
    }
}
