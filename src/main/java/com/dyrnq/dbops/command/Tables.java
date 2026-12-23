package com.dyrnq.dbops.command;

import cn.hutool.json.JSONUtil;
import com.dyrnq.dbops.dialect.Dialects;
import java.util.concurrent.Callable;
import org.noear.solon.data.sql.SqlUtils;
import picocli.CommandLine;

@CommandLine.Command(
        mixinStandardHelpOptions = true,
        showDefaultValues = true,
        name = "tables",
        aliases = {"t"},
        description = "print tables info")
public class Tables extends CommonOptions implements Callable<Integer> {

    @Override
    public Integer call() throws Exception {
        SqlUtils sqlUtils = SqlUtils.ofName(ds);
        System.out.println(JSONUtil.toJsonPrettyStr(Dialects.of(sqlUtils).tables(sqlUtils)));
        return 0;
    }
}
