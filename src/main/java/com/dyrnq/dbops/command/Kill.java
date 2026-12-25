package com.dyrnq.dbops.command;

import cn.hutool.json.JSONUtil;
import com.dyrnq.dbops.dialect.Dialect;
import com.dyrnq.dbops.dialect.Dialects;
import com.dyrnq.dbops.utils.Datasources;
import java.sql.SQLException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import org.noear.solon.data.sql.SqlUtils;
import picocli.CommandLine;

/**
 * 杀掉一个连接。
 *
 * <p>连接 id 就是 {@code process} 列表里的那个 Id。默认断掉整个连接,
 * 加 {@code --query} 只打断它正在跑的那条语句,连接本身留着。
 *
 * @author dyrnq
 */
@CommandLine.Command(
        mixinStandardHelpOptions = true,
        showDefaultValues = true,
        name = "kill",
        description = "kill a connection, or only the query it is running")
public class Kill extends DsOptions implements Callable<Integer> {

    @CommandLine.Parameters(index = "0", paramLabel = "ID", description = "connection id, the one shown by `process`")
    Long id;

    @CommandLine.Option(
            names = {"-q", "--query"},
            description = "only kill the statement the connection is running, keep the connection")
    boolean queryOnly;

    @Override
    public Integer call() throws Exception {
        SqlUtils sqlUtils = Datasources.ofName(ds);
        Dialect dialect = Dialects.of(sqlUtils);

        // 先看一眼要杀的是谁:kill 是个挺重的操作,打错 id 代价不小
        Map<String, Object> target = find(dialect.processes(sqlUtils, false), id);

        String what = queryOnly ? "语句" : "连接";
        Map<String, Object> result;
        try {
            result = dialect.kill(sqlUtils, id, queryOnly);
        } catch (SQLException e) {
            System.err.println("终止" + what + " " + id + " 失败：" + e.getMessage());
            if (e.getErrorCode() == 1317
                    || (e.getMessage() != null && e.getMessage().contains("interrupted"))) {
                // MySQL: 杀掉了自己正在执行的语句 —— 多半是杀的就是 dbops 自己那条连接
                System.err.println("（连接在执行途中被打断。如果杀的是 dbops 自己那条连接，就会这样。）");
            }
            if (verbose) {
                e.printStackTrace(System.err);
            }
            return 1;
        }

        if (!Boolean.TRUE.equals(result.get("ok"))) {
            System.err.println("没能终止" + what + " " + id + "（id 不存在，或者没有权限动它）");
            return 1;
        }

        Map<String, Object> out = new LinkedHashMap<>();
        out.put("Id", id);
        out.put("action", queryOnly ? "kill-query" : "kill-connection");
        out.put("ok", true);
        if (target != null) {
            out.put("connection", target);
        }
        System.out.println(JSONUtil.toJsonPrettyStr(out));
        return 0;
    }

    /** 在连接列表里找 id 对应的那一行 */
    private Map<String, Object> find(List<Map> processes, long id) {
        if (processes == null) {
            return null;
        }
        for (Map row : processes) {
            Object value = row.get("Id");
            if (value == null) {
                continue;
            }
            // MySQL 给的是 Long,PG 给的是 Integer,都按文本比
            if (String.valueOf(value).equals(String.valueOf(id))) {
                return row;
            }
        }
        return null;
    }
}
