package com.dyrnq.dbops.command;

import cn.hutool.json.JSONUtil;
import com.dyrnq.dbops.dialect.Dialect;
import com.dyrnq.dbops.dialect.Dialects;
import com.dyrnq.dbops.utils.Datasources;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import org.noear.solon.data.sql.SqlUtils;
import picocli.CommandLine;

/**
 * 看一条 SQL 的执行计划。
 *
 * <p>默认只是让数据库"算一下打算怎么跑",语句不会真的执行。
 * 加 {@code --analyze} 会真的跑一遍,拿得到真实耗时和实际行数 ——
 * MySQL 上写操作会真的生效,PG 里则在事务里跑完回滚。
 *
 * @author dyrnq
 */
@CommandLine.Command(
        mixinStandardHelpOptions = true,
        showDefaultValues = true,
        name = "explain",
        description = "show the execution plan of a SQL statement")
public class Explain extends CommonOptions implements Callable<Integer> {

    @CommandLine.Option(
            names = {"--analyze"},
            description = "run the statement for real and collect the actual timings")
    boolean analyze;

    @Override
    public Integer call() throws Exception {
        SqlUtils sqlUtils = Datasources.ofName(ds);
        Dialect dialect = Dialects.of(sqlUtils);

        if (verbose) {
            System.err.println("explain: " + sql + (analyze ? "  (analyze: 会真的执行这条语句)" : ""));
        }

        List<Map> plan = dialect.explain(sqlUtils, sql, analyze);

        Map<String, Object> out = new LinkedHashMap<>();
        out.put("dialect", dialect.name());
        out.put("sql", sql);
        out.put("analyze", analyze);
        out.put("plan", plan);
        System.out.println(JSONUtil.toJsonPrettyStr(out));
        return 0;
    }
}
