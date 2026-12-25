package com.dyrnq.dbops.command;

import com.dyrnq.dbops.dialect.Dialects;
import com.dyrnq.dbops.utils.Datasources;
import java.sql.SQLException;
import java.util.concurrent.Callable;
import org.noear.solon.data.sql.SqlUtils;
import picocli.CommandLine;

/**
 * 导出一张表的建表语句。
 *
 * <p>输出的是纯 SQL,不套 JSON,方便直接重定向成文件:
 * {@code dbops ddl t_user > init.sql}。
 *
 * @author dyrnq
 */
@CommandLine.Command(
        mixinStandardHelpOptions = true,
        showDefaultValues = true,
        name = "ddl",
        description = "print the CREATE TABLE statement of a table")
public class Ddl extends DsOptions implements Callable<Integer> {

    @CommandLine.Parameters(index = "0", paramLabel = "TABLE", description = "the table to look at")
    String table;

    @CommandLine.Option(
            names = {"--schema"},
            description = "the schema the table lives in; default = the current one")
    String schema;

    @Override
    public Integer call() throws Exception {
        SqlUtils sqlUtils = Datasources.ofName(ds);
        try {
            System.out.println(Dialects.of(sqlUtils).ddl(sqlUtils, schema, table));
            return 0;
        } catch (SQLException e) {
            System.err.println("取表 " + table + " 的建表语句失败:" + e.getMessage());
            if (verbose) {
                e.printStackTrace(System.err);
            }
            return 1;
        }
    }
}
