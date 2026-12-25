package com.dyrnq.dbops.command;

import com.dyrnq.dbops.dialect.Dialect;
import com.dyrnq.dbops.dialect.Dialects;
import com.dyrnq.dbops.utils.Datasources;
import com.dyrnq.dbops.utils.Values;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;
import org.noear.solon.data.sql.SqlUtils;
import picocli.CommandLine;

/**
 * 把一个 schema 导成 Markdown 文档:每张表一张字段表,字段的类型、可空、默认值、
 * 主键/唯一/普通索引、注释都在里面。
 *
 * <p>参考 mysql_markdown 那个工具的排版(中英文两套表头、逗号分隔的正则挑表),
 * 但走的是方言层,所以 PostgreSQL 上也能用。
 *
 * @author dyrnq
 */
@CommandLine.Command(
        mixinStandardHelpOptions = true,
        showDefaultValues = true,
        name = "markdown",
        aliases = {"md"},
        description = "export the schema of a database as a markdown document")
public class Markdown extends DsOptions implements Callable<Integer> {

    /** 表头和几个标签,中英文两套 */
    private static final Map<String, Labels> LABELS = new LinkedHashMap<>();

    static {
        LABELS.put("cn", new Labels("| 序号 | 名称 | 描述 | 类型 | 键 | 为空 | 额外 | 默认值 |", "唯一", "索引"));
        LABELS.put(
                "en",
                new Labels(
                        "| SN | Name | Description | Type | Key | Is Null | Extra | Default value |",
                        "unique",
                        "Indexes"));
    }

    /** 表格的分隔行,两个语言都一样 */
    private static final String SEPARATOR = "| :--: | :--: | :--: | :--: | :--: | :--: | :--: | :--: |";

    @CommandLine.Option(
            names = {"--schema"},
            description = "the schema to export; default = the current one")
    String schema;

    @CommandLine.Option(
            names = {"-t", "--tables"},
            description = "which tables to export: comma separated, each item is a regexp; default = all tables")
    String tables;

    @CommandLine.Option(
            names = {"-l", "--language"},
            description = "the language of the header: cn, en",
            defaultValue = "cn")
    String language;

    @CommandLine.Option(
            names = {"-o", "--output"},
            description = "write the document to this file; default = stdout")
    String output;

    @Override
    public Integer call() throws Exception {
        SqlUtils sqlUtils = Datasources.ofName(ds);
        Dialect dialect = Dialects.of(sqlUtils);

        Labels labels = LABELS.get(language == null ? "" : language.toLowerCase());
        if (labels == null) {
            System.err.println(
                    "language " + language + " is not supported yet; support: " + String.join(", ", LABELS.keySet()));
            return 1;
        }

        String sch = schema == null || schema.isBlank() ? dialect.currentSchema(sqlUtils) : schema;

        // 不给 -t 就是这个库的所有表
        List<String> selected = select(dialect.tableNames(sqlUtils, sch), tables);

        StringBuilder sb = new StringBuilder();
        sb.append("## ").append(sch).append(" tables message\n");

        for (int i = 0; i < selected.size(); i++) {
            String table = selected.get(i);
            Map<String, Object> structure = dialect.describe(sqlUtils, sch, table);

            sb.append("#### ").append(i + 1).append("、 ").append(table).append("\n");

            // 表的注释
            String tableComment = Values.cellStr(structure, "comment");
            if (tableComment != null && !tableComment.isEmpty()) {
                sb.append(cell(tableComment)).append("\n");
            }

            Object columns = structure.get("columns");
            if (columns instanceof List && !((List<?>) columns).isEmpty()) {
                sb.append("\n")
                        .append(labels.header)
                        .append("\n")
                        .append(SEPARATOR)
                        .append("\n");
                int position = 0;
                for (Object item : (List<?>) columns) {
                    if (!(item instanceof Map)) {
                        continue;
                    }
                    Map<String, Object> column = (Map<String, Object>) item;
                    position++;
                    sb.append("| ")
                            .append(position)
                            .append(" | `")
                            .append(cell(Values.cellStr(column, "name")))
                            .append("` | ")
                            .append(cell(Values.cellStr(column, "comment")))
                            .append(" | ")
                            .append(cell(Values.cellStr(column, "type")))
                            .append(" | ")
                            .append(cell(Values.cellStr(column, "key")))
                            .append(" | ")
                            .append(cell(Values.cellStr(column, "nullable")))
                            .append(" | ")
                            .append(cell(Values.cellStr(column, "extra")))
                            .append(" | ")
                            .append(cell(Values.cellStr(column, "default")))
                            .append(" |\n");
                }
                sb.append("\n");
            }

            // 索引:字段表里的"键"列只有 PRI/UNI/MUL 一个标志,
            // 索引名和它包含哪些字段在这儿才看得到
            appendIndexes(sb, structure, labels);
            sb.append("\n");
        }

        String content = sb.toString();
        if (output == null || output.isBlank()) {
            System.out.print(content);
        } else {
            Files.write(Path.of(output), content.getBytes(StandardCharsets.UTF_8));
            System.out.println("文档已经写到 " + output);
        }
        return 0;
    }

    /** 表下面补一段索引 */
    private void appendIndexes(StringBuilder sb, Map<String, Object> structure, Labels labels) {
        Object indexes = structure.get("indexes");
        if (!(indexes instanceof List) || ((List<?>) indexes).isEmpty()) {
            return;
        }
        sb.append(labels.indexes).append(":\n");
        for (Object item : (List<?>) indexes) {
            if (!(item instanceof Map)) {
                continue;
            }
            Map<String, Object> index = (Map<String, Object>) item;
            List<String> columns = new ArrayList<>();
            Object columnList = index.get("columns");
            if (columnList instanceof List) {
                for (Object column : (List<?>) columnList) {
                    columns.add(cell(column == null ? "" : String.valueOf(column)));
                }
            }
            sb.append("- `").append(cell(Values.cellStr(index, "name"))).append("` ");
            if (Values.bool(index.get("unique"))) {
                sb.append(labels.unique).append(" ");
            }
            String type = Values.cellStr(index, "type");
            if (type != null && !type.isEmpty()) {
                sb.append(cell(type)).append(" ");
            }
            sb.append("(").append(String.join(", ", columns)).append(")\n");
        }
    }

    /**
     * 挑表。
     *
     * <p>不传就是全部表;传了就是逗号分隔的几项,每一项当正则去匹配表名。
     * 正则不锚定(用的是 find 不是 matches),所以 {@code order} 能匹到
     * {@code t_order_sink},跟 mysql_markdown 一个脾气。
     */
    private List<String> select(List<String> all, String filter) {
        if (filter == null || filter.isBlank()) {
            return all;
        }
        List<Pattern> patterns = new ArrayList<>();
        for (String item : filter.split(",")) {
            String trimmed = item.trim();
            if (trimmed.isEmpty()) {
                continue;
            }
            try {
                patterns.add(Pattern.compile(trimmed));
            } catch (PatternSyntaxException e) {
                throw new IllegalArgumentException("挑表用的正则 \"" + trimmed + "\" 写错了:" + e.getMessage());
            }
        }

        List<String> selected = new ArrayList<>();
        for (String table : all) {
            for (Pattern pattern : patterns) {
                if (pattern.matcher(table).find()) {
                    selected.add(table);
                    break;
                }
            }
        }
        return selected;
    }

    /**
     * 表格单元里的文本。
     *
     * <p>竖线要转义,不然会被当成列的分隔;换行要去掉,不然表格会被拆成两半。
     */
    private String cell(String value) {
        if (value == null) {
            return "";
        }
        return value.replace("|", "\\|").replace("\r", "").replace("\n", "");
    }

    /** 一个语言的表头和标签 */
    private static final class Labels {
        final String header;
        final String unique;
        final String indexes;

        Labels(String header, String unique, String indexes) {
            this.header = header;
            this.unique = unique;
            this.indexes = indexes;
        }
    }
}
