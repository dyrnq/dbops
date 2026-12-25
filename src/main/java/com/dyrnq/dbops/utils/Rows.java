package com.dyrnq.dbops.utils;

import java.util.Collections;
import java.util.List;

/**
 * 查询结果的一些零碎处理。
 *
 * @author dyrnq
 */
public final class Rows {

    private Rows() {}

    /**
     * solon 的 {@code queryRowList} 在没有结果行的时候给的是 null 而不是空列表,
     * 这里统一兜一下,免得调用方拿到 null,再炸一个看不懂的空指针。
     */
    public static <T> List<T> orEmpty(List<T> rows) {
        return rows == null ? Collections.emptyList() : rows;
    }
}
