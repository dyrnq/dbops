package com.dyrnq.dbops.command;

import cn.hutool.json.JSONUtil;
import com.dyrnq.dbops.dialect.Dialect;
import com.dyrnq.dbops.dialect.Dialects;
import com.dyrnq.dbops.utils.Datasources;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import org.noear.solon.data.sql.SqlUtils;
import picocli.CommandLine;

/**
 * 看一张表长什么样:字段、类型、能不能为空、默认值、主键/唯一/普通索引、注释。
 *
 * @author dyrnq
 */
@CommandLine.Command(
        mixinStandardHelpOptions = true,
        showDefaultValues = true,
        name = "desc",
        aliases = {"describe"},
        description = "print the structure of a table: columns and indexes")
public class Desc extends DsOptions implements Callable<Integer> {

    @CommandLine.Parameters(index = "0", paramLabel = "TABLE", description = "the table to look at")
    String table;

    @CommandLine.Option(
            names = {"--schema"},
            description = "the schema the table lives in; default = the current one")
    String schema;

    @Override
    public Integer call() throws Exception {
        SqlUtils sqlUtils = Datasources.ofName(ds);
        Dialect dialect = Dialects.of(sqlUtils);

        Map<String, Object> structure = dialect.describe(sqlUtils, schema, table);
        Object columns = structure.get("columns");
        if (!(columns instanceof List) || ((List<?>) columns).isEmpty()) {
            System.err.println("表 " + table + " 不存在(" + dialect.name() + ",schema " + structure.get("schema") + ")");
            return 1;
        }

        System.out.println(JSONUtil.toJsonPrettyStr(structure));
        return 0;
    }
}
