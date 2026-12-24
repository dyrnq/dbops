package com.dyrnq.dbops.exception;

/**
 * 找不到数据源。
 *
 * <p>solon 自己在数据源不存在时不报错，只是等到执行 SQL 时才在内部抛一个空指针
 * （{@code ds is null}），使用者看到的是一堆框架内部栈，看不出是配置的事。
 * 这里换成一个能看懂的提示。
 */
public class DatasourceNotFoundException extends RuntimeException {

    public DatasourceNotFoundException(String message) {
        super(message);
    }
}
