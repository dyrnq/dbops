package com.dyrnq.dbops.command;

import cn.hutool.json.JSONUtil;
import com.dyrnq.dbops.dialect.Dialects;
import java.util.Map;
import java.util.concurrent.Callable;
import org.noear.solon.data.sql.SqlUtils;
import picocli.CommandLine;

@CommandLine.Command(
        mixinStandardHelpOptions = true,
        showDefaultValues = true,
        name = "info",
        aliases = {"i"},
        description = "Return low-level information")
public class Info extends CommonOptions implements Callable<Integer> {
    @CommandLine.Option(names = {"--vars"})
    boolean vars;

    @Override
    public Integer call() throws Exception {
        SqlUtils sqlUtils = SqlUtils.ofName(ds);
        Map<String, Object> objectMap = Dialects.of(sqlUtils).info(sqlUtils, vars);
        System.out.println(JSONUtil.toJsonPrettyStr(objectMap));
        return 0;
    }
}
