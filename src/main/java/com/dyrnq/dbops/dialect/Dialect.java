package com.dyrnq.dbops.dialect;

import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import org.noear.solon.data.sql.SqlUtils;

/**
 * 数据库方言。
 *
 * <p>dbops 最初是纯 MySQL 工具,好几个子命令里直接写了 MySQL 专有的 SQL
 * ({@code DATABASE()}、{@code SHOW VARIABLES}、{@code SHOW PROCESSLIST}、{@code @@time_zone} ...),
 * 拿到 PostgreSQL 上会直接报语法错。这里把差异收敛到方言里,能等价替换的换成 PG 的写法。
 *
 * <p>目前只有 MySQL 和 PostgreSQL 两套实现,其它数据库一律按 MySQL 处理。
 *
 * @author dyrnq
 */
public interface Dialect {

    /** 方言名,用于报错提示 */
    String name();

    /** 当前 schema 下的表 */
    List<Map> tables(SqlUtils sqlUtils) throws SQLException;

    /** 服务器参数:参数名 -> 参数值 */
    Map<String, String> variables(SqlUtils sqlUtils) throws SQLException;

    /** 服务器概要信息 */
    Map<String, Object> info(SqlUtils sqlUtils, boolean withVars) throws SQLException;

    /** 当前连接列表 */
    List<Map> processes(SqlUtils sqlUtils, boolean full) throws SQLException;

    /**
     * 是否支持按 schema 生成 DDL。
     *
     * <p>{@code schema-diff} 和 {@code schema-to-doris} 都依赖 {@code SHOW CREATE TABLE} 这类
     * MySQL 专有语法,PG 没有等价物,所以在 PG 上这两个命令会明确报"只支持 MySQL",
     * 而不是抛一堆看不懂的 SQL 错误。
     */
    boolean supportsSchemaDdl();
}
