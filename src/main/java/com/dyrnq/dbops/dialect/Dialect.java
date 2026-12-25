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

    /**
     * 服务器参数:参数名 -> 参数值。
     *
     * @param like 参数名的 SQL LIKE 模式(大小写敏感, {@code %} 匹配任意长, {@code _} 匹配一个字符);
     *             null = 不过滤,全量返回
     */
    Map<String, String> variables(SqlUtils sqlUtils, String like) throws SQLException;

    /** 服务器概要信息 */
    Map<String, Object> info(SqlUtils sqlUtils, boolean withVars) throws SQLException;

    /** 当前连接列表 */
    List<Map> processes(SqlUtils sqlUtils, boolean full) throws SQLException;

    /**
     * 执行计划。
     *
     * @param sql 要解释的 SQL
     * @param analyze true = 真的跑一遍再统计(拿得到真实耗时和实际行数);
     *                MySQL 上写操作会真的生效,PG 里则在事务里跑完回滚
     * @return 计划内容
     */
    List<Map> explain(SqlUtils sqlUtils, String sql, boolean analyze) throws SQLException;

    /**
     * 终止一个连接(或只终止它正在跑的那条语句)。
     *
     * @param id 连接 id,就是 {@link #processes} 里那个 Id
     * @param statementOnly true = 只打断当前语句,连接留着;false = 整个连接断开
     * @return 里面带 {@code ok}:数据库到底动没动手(id 不存在或者没权限时是 false)
     */
    Map<String, Object> kill(SqlUtils sqlUtils, long id, boolean statementOnly) throws SQLException;

    /**
     * 是否支持按 schema 生成 DDL。
     *
     * <p>{@code schema-diff} 和 {@code schema-to-doris} 都依赖 {@code SHOW CREATE TABLE} 这类
     * MySQL 专有语法,PG 没有等价物,所以在 PG 上这两个命令会明确报"只支持 MySQL",
     * 而不是抛一堆看不懂的 SQL 错误。
     */
    boolean supportsSchemaDdl();

    /**
     * 表结构:字段 + 索引。
     *
     * @param schema 表所在的 schema;null 或空 = 当前所在的 schema
     * @param table 表名
     * @return 里面带 {@code table} / {@code schema} / {@code columns} / {@code indexes};
     *         表不存在时 columns 是空的
     */
    Map<String, Object> describe(SqlUtils sqlUtils, String schema, String table) throws SQLException;

    /**
     * 建表语句。
     *
     * @param schema 表所在的 schema;null 或空 = 当前所在的 schema
     * @param table 表名
     * @return 建表语句,拿到就能直接执行
     */
    String ddl(SqlUtils sqlUtils, String schema, String table) throws SQLException;
}
