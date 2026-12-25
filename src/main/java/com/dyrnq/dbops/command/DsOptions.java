package com.dyrnq.dbops.command;

import picocli.CommandLine;

/**
 * 所有要连库的子命令共用的选项。
 *
 * <p>{@link CommonOptions} 在这之上再加 {@code --sql}，只给真正要跑 SQL 的命令用
 * （{@code exec} / {@code explain}）；像 {@code kill} 这种跟 SQL 无关的命令就别挂着它。
 */
public class DsOptions {
    @CommandLine.Option(
            names = {"-v", "--verbose"},
            description = "explain what is being done")
    boolean verbose;

    @CommandLine.Option(
            names = {"--ds", "-ds"},
            description = "datasource name",
            defaultValue = "default")
    String ds;
}
