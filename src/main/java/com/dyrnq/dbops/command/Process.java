package com.dyrnq.dbops.command;

import cn.hutool.json.JSONUtil;
import com.dyrnq.dbops.dialect.Dialects;
import com.dyrnq.dbops.utils.Datasources;
import java.util.concurrent.Callable;
import org.noear.solon.data.sql.SqlUtils;
import picocli.CommandLine;

@CommandLine.Command(
        mixinStandardHelpOptions = true,
        showDefaultValues = true,
        name = "process",
        aliases = {"ps"},
        description = "process list")
public class Process extends CommonOptions implements Callable<Integer> {
    @CommandLine.Option(names = {"--full"})
    boolean full;

    @Override
    public Integer call() throws Exception {
        SqlUtils sqlUtils = Datasources.ofName(ds);
        System.out.println(JSONUtil.toJsonPrettyStr(Dialects.of(sqlUtils).processes(sqlUtils, full)));
        return 0;
    }
}
