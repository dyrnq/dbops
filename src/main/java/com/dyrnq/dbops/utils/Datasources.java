package com.dyrnq.dbops.utils;

import com.dyrnq.dbops.Main;
import com.dyrnq.dbops.exception.DatasourceNotFoundException;
import java.util.ArrayList;
import java.util.List;
import javax.sql.DataSource;
import org.noear.solon.Solon;
import org.noear.solon.core.BeanWrap;
import org.noear.solon.data.sql.SqlUtils;

/**
 * 按名字取数据源。
 *
 * <p>solon 自己的 {@code SqlUtils.ofName(name)} 在数据源不存在时不报错，
 * 而是给出一个 DataSource 为 null 的 SqlUtils，等执行 SQL 时才在 solon 内部
 * 抛空指针（{@code ds is null}）。使用者看到的是框架内部栈，完全看不出是配置的事。
 *
 * <p>这里先查一遍：查不到就把情况说清楚——配置文件在哪、里面配了哪些数据源、
 * 应该怎么写。
 */
public final class Datasources {

    private Datasources() {}

    private static final String EXAMPLE = """
            solon:
              dataSources:
                default:
                  class: com.zaxxer.hikari.HikariDataSource
                  jdbcUrl: jdbc:mysql://127.0.0.1:3306/example?characterEncoding=utf-8&useSSL=false&allowPublicKeyRetrieval=true
                  driverClassName: com.mysql.cj.jdbc.Driver
                  username: root
                  password: 123456
            """;

    /**
     * 取名为 name 的数据源。
     *
     * @param name 数据源名，即配置里 {@code solon.dataSources} 下面那一项
     * @return 可用的 SqlUtils
     * @throws DatasourceNotFoundException 数据源不存在
     */
    public static SqlUtils ofName(String name) {
        Object bean = Solon.context().getBean(name);
        if (bean instanceof DataSource) {
            return SqlUtils.of((DataSource) bean);
        }
        throw new DatasourceNotFoundException(describe(name, bean));
    }

    private static String describe(String name, Object bean) {
        StringBuilder msg = new StringBuilder();
        msg.append("找不到数据源 \"").append(name).append("\"。\n");

        String configFile = Main.configFile();
        if (configFile == null) {
            msg.append("\n配置文件：").append(Main.configDir()).append("/config.yaml（或 config.yml）—— 不存在\n");
            msg.append("\n请创建它，内容例如：\n");
            msg.append(EXAMPLE);
            msg.append("\n也可以用 --ds <名字> 指定别的数据源。\n");
        } else {
            msg.append("\n配置文件：").append(configFile).append('\n');
            List<String> names = configuredNames();
            if (!names.isEmpty()) {
                msg.append("里面配置的数据源：").append(String.join("、", names)).append('\n');
            }
            msg.append("\n用 --ds <名字> 换一个，或者在配置文件里加上名为 \"").append(name).append("\" 的数据源。\n");
        }

        if (bean != null) {
            // 名字被别的 bean 占了：说明用户写的名字撞车了，也说清楚
            msg.append("\n（另外：\"").append(name).append("\" 这个名字已经被别的 bean 占用，它不是数据源。）\n");
        }
        return msg.toString();
    }

    /** 已经配好的数据源名字，用来告诉用户"可以选哪个"。 */
    private static List<String> configuredNames() {
        List<String> names = new ArrayList<>();
        try {
            for (BeanWrap wrap : Solon.context().getWrapsOfType(DataSource.class)) {
                String wrapName = wrap.name();
                if (wrapName == null) {
                    continue;
                }
                // 配置里写的是 default!（solon 的"必需"标记），bean 名字不带感叹号
                names.add(wrapName.endsWith("!") ? wrapName.substring(0, wrapName.length() - 1) : wrapName);
            }
        } catch (Throwable e) {
            // 列不出来也不影响报错本身
        }
        names.sort(String::compareTo);
        return names;
    }
}
