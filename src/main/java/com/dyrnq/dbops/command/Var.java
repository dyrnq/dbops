package com.dyrnq.dbops.command;

import com.dyrnq.dbops.dialect.Dialects;
import com.dyrnq.dbops.utils.Datasources;
import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import java.util.Map;
import java.util.concurrent.Callable;
import org.noear.solon.data.sql.SqlUtils;
import picocli.CommandLine;

@CommandLine.Command(
        mixinStandardHelpOptions = true,
        showDefaultValues = true,
        name = "variables",
        aliases = {"var", "vars"},
        description = "Variables")
public class Var extends CommonOptions implements Callable<Integer> {
    @Override
    public Integer call() throws Exception {
        SqlUtils sqlUtils = Datasources.ofName(ds);
        Map<String, String> vars = Dialects.of(sqlUtils).variables(sqlUtils);
        Gson gson = new GsonBuilder().setPrettyPrinting().create();
        System.out.print(gson.toJson(vars));
        return 0;
    }
}
