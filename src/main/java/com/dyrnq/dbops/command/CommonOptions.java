package com.dyrnq.dbops.command;

import picocli.CommandLine;

public class CommonOptions extends DsOptions {
    @CommandLine.Option(
            names = {"-s", "--sql"},
            description = "sql",
            defaultValue = "select 1=1;")
    String sql;
}
