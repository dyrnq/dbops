package com.dyrnq.dbops.utils;

import java.util.Map;

/**
 * 取值的小工具。
 *
 * <p>数据库回来的列值类型不统一：数字可能是 Integer 也可能是 BigDecimal,
 * 布尔可能是 Boolean 也可能是 0/1,列名的大小写也随数据库和驱动的写法而变
 * (information_schema 是全大写,pg_catalog 的别名是小写)。
 */
public final class Values {

    private Values() {}

    /** null-safe 的 toString */
    public static String str(Object value) {
        return value == null ? null : String.valueOf(value);
    }

    /**
     * 取 Map 里的值,列名大小写不敏感。
     *
     * @param row 一行数据
     * @param name 列名(给全大写或全小写都行)
     * @return 这一列的值,没有这一列或者值为 null 都是 null
     */
    public static Object cell(Map row, String name) {
        if (row == null || name == null) {
            return null;
        }
        Object value = row.get(name);
        if (value != null) {
            return value;
        }
        // 键名对不上就退一步按大小写不敏感再找一遍
        for (Object key : row.keySet()) {
            if (key != null && name.equalsIgnoreCase(String.valueOf(key))) {
                return row.get(key);
            }
        }
        return null;
    }

    /** 取 Map 里的值并转成字符串 */
    public static String cellStr(Map row, String name) {
        return str(cell(row, name));
    }

    /**
     * 转成布尔。
     *
     * <p>true/1/"1"/"t"/"true" 都算 true,其余(含 null)算 false。
     */
    public static boolean bool(Object value) {
        if (value == null) {
            return false;
        }
        if (value instanceof Boolean) {
            return (Boolean) value;
        }
        if (value instanceof Number) {
            return ((Number) value).intValue() != 0;
        }
        String s = String.valueOf(value).trim();
        return "1".equals(s) || "t".equalsIgnoreCase(s) || "true".equalsIgnoreCase(s) || "yes".equalsIgnoreCase(s);
    }
}
