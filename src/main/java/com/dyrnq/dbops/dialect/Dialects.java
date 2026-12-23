package com.dyrnq.dbops.dialect;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import org.noear.solon.data.sql.SqlUtils;

/**
 * 方言工厂:按数据源实际的数据库类型挑实现。
 *
 * @author dyrnq
 */
public final class Dialects {

    private Dialects() {}

    /**
     * 取数据源对应的方言。
     *
     * <p>用 JDBC 的 {@link DatabaseMetaData#getDatabaseProductName()} 判断,
     * 拿不到(连不上之类)就按 MySQL 处理 —— 反正后面的查询也会失败。
     */
    public static Dialect of(SqlUtils sqlUtils) {
        return of(productName(sqlUtils));
    }

    static Dialect of(String productName) {
        if (productName != null) {
            String p = productName.toLowerCase();
            if (p.contains("postgres")) {
                return new PostgreSqlDialect();
            }
        }
        return new MySqlDialect();
    }

    private static String productName(SqlUtils sqlUtils) {
        try (Connection conn = sqlUtils.getDataSource().getConnection()) {
            DatabaseMetaData metaData = conn.getMetaData();
            return metaData == null ? null : metaData.getDatabaseProductName();
        } catch (Exception e) {
            return null;
        }
    }
}
