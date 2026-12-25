package com.dyrnq.dbops;

import cn.hutool.core.io.FileUtil;
import com.dyrnq.dbops.command.*;
import com.dyrnq.dbops.command.Process;
import com.dyrnq.dbops.exception.DatasourceNotFoundException;
import java.io.File;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.commons.lang3.RegExUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.Strings;
import org.apache.commons.lang3.SystemUtils;
import org.noear.solon.Solon;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import picocli.CommandLine;

@picocli.CommandLine.Command(
        subcommands = {
            Exec.class,
            Var.class,
            Version.class,
            BCryptPassword.class,
            SchemaDiff.class,
            SchemaToDoris.class,
            Info.class,
            Process.class,
            Tables.class,
            Db.class,
            Kill.class,
            Explain.class,
            Desc.class,
            Ddl.class,
            Markdown.class
        },
        mixinStandardHelpOptions = true,
        showDefaultValues = true)
public class Main implements Runnable {
    private static final Logger log = LoggerFactory.getLogger(Main.class);

    /** 配置目录，即 <user.home>/.dbops */
    private static final AtomicReference<String> CONFIG_DIR = new AtomicReference<>();

    /** 实际加载的配置文件；没找到就是 null */
    private static final AtomicReference<String> CONFIG_FILE = new AtomicReference<>();

    /** 配置目录（<user.home>/.dbops），报"找不到数据源"时告诉用户配置该放哪 */
    public static String configDir() {
        return CONFIG_DIR.get();
    }

    /** 已经加载的配置文件；null 表示一个都没找到 */
    public static String configFile() {
        return CONFIG_FILE.get();
    }

    /**
     * solon-aot 处理期标识。
     *
     * <p>solon-aot 在构建期会以 main 入口拉起一次应用来采集 native-image 元信息，
     * 此时不能退出 JVM，否则元数据还没落盘进程就没了。
     */
    private static final String AOT_PROCESSING = "solon.aot.processing";

    public static String homeAbsolutePath(String home, String appName) {
        String homeAbsolutePath = "";
        String systemUserDir = SystemUtils.getUserHome().getAbsolutePath();
        if (StringUtils.isBlank(home)) {
            homeAbsolutePath = StringUtils.joinWith(File.separator, systemUserDir, appName);
        } else {
            if (Strings.CS.startsWith(home, "~")) {
                homeAbsolutePath = RegExUtils.replaceFirst(home, "~", systemUserDir);
            } else {
                homeAbsolutePath = home;
            }
        }
        return homeAbsolutePath;
    }

    public static void main(String[] args) {

        Solon.start(Main.class, args, app -> {
            String homeDir = homeAbsolutePath("", "." + app.cfg().appName());
            CONFIG_DIR.set(homeDir);
            String[] files = new String[] {"config.yaml", "config.yml"};
            for (String file : files) {
                String yamlFile = StringUtils.joinWith(File.separator, homeDir, file);
                if (FileUtil.exist(yamlFile)) {
                    log.info("load config yaml {}", yamlFile);
                    app.cfg().loadAdd(yamlFile);
                    CONFIG_FILE.compareAndSet(null, yamlFile);
                }
            }
        });

        Main app = new Main();
        CommandLine cmd = new CommandLine(app);
        // 找不到数据源这种"配置没写对"的错，打一句人话就够了，不用甩框架内部栈
        cmd.setExecutionExceptionHandler((ex, commandLine, parseResult) -> {
            if (ex instanceof DatasourceNotFoundException) {
                commandLine.getErr().println(ex.getMessage());
            } else {
                ex.printStackTrace(commandLine.getErr());
            }
            commandLine.getErr().flush();
            return commandLine.getCommandSpec().exitCodeOnExecutionException();
        });

        int code = cmd.execute(args);

        if (System.getProperty(AOT_PROCESSING) == null) {
            System.exit(code);
        }
    }

    @Override
    public void run() {}
}
