package com.dyrnq.dbops.command;

import cn.hutool.json.JSONUtil;
import com.dyrnq.dbops.utils.Datasources;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import org.noear.solon.data.sql.SqlUtils;
import picocli.CommandLine;

@CommandLine.Command(
        mixinStandardHelpOptions = true,
        showDefaultValues = true,
        name = "db",
        aliases = {"d"},
        description = "database list")
public class Db extends CommonOptions implements Callable<Integer> {

    @Override
    public Integer call() throws Exception {
        SqlUtils sqlUtils = Datasources.ofName(ds);
        String sql = "SELECT * FROM information_schema.SCHEMATA";
        List<Map> mapSchema = sqlUtils.sql(sql).queryRowList(Map.class);
        System.out.println(JSONUtil.toJsonPrettyStr(mapSchema));
        return 0;
    }
}
