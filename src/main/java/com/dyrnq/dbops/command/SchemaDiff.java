package com.dyrnq.dbops.command;

import com.dyrnq.dbops.dialect.Dialect;
import com.dyrnq.dbops.dialect.Dialects;
import com.dyrnq.dbops.utils.Datasources;
import com.dyrnq.dbops.utils.Values;
import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import java.util.*;
import java.util.concurrent.Callable;
import java.util.stream.Collectors;
import org.noear.snack4.ONode;
import org.noear.solon.data.sql.SqlUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import picocli.CommandLine;

@CommandLine.Command(
        mixinStandardHelpOptions = true,
        showDefaultValues = true,
        name = "schema-diff",
        aliases = {"sd"},
        description = "SchemaDiff")
public class SchemaDiff implements Callable<Integer> {
    private static final Logger log = LoggerFactory.getLogger(SchemaDiff.class);

    /**
     * 比字段时看的属性。
     *
     * <p>这几个都是列定义能表达的,不一样的时候才需要生成 ALTER 语句。
     * 主键/唯一索引不在里面 —— 它们靠约束,ALTER COLUMN 改不了,单独在注释里提一句。
     */
    private static final List<String> COLUMN_PROPERTIES =
            Arrays.asList("type", "nullable", "default", "extra", "comment");

    @CommandLine.Option(
            names = {"-source-ds", "--source-ds", "-S"},
            description = "source datasource name",
            defaultValue = "default")
    String sourceDatasource;

    @CommandLine.Option(
            names = {"-target-ds", "--target-ds", "-T"},
            description = "target datasource name",
            defaultValue = "default")
    String targetDatasource;

    @CommandLine.Option(
            names = {"-source", "--source", "--source-schema"},
            description = "source schema",
            defaultValue = "")
    String sourceSchema;

    @CommandLine.Option(
            names = {"-target", "--target", "--target-schema"},
            description = "target schema",
            defaultValue = "")
    String targetSchema;

    @CommandLine.Option(
            names = {"-t", "--type"},
            description = "object type to compare (table, view, procedure, function, trigger, event)",
            defaultValue = "table")
    String type;

    @CommandLine.Option(
            names = {"-F", "--format"},
            description = "output format (json, text)",
            defaultValue = "text")
    String format;

    @CommandLine.Option(
            names = {"-d", "--drop"},
            description = "include drop statements for objects only in target",
            defaultValue = "false")
    boolean includeDrop;

    @Override
    public Integer call() throws Exception {
        try {
            SqlUtils sourceSqlUtils = Datasources.ofName(sourceDatasource);
            SqlUtils targetSqlUtils = Datasources.ofName(targetDatasource);

            Dialect sourceDialect = Dialects.of(sourceSqlUtils);
            Dialect targetDialect = Dialects.of(targetSqlUtils);

            // If sourceSchema or targetSchema is empty, get the default schema from the datasource
            String sourceSchema = this.sourceSchema;
            String targetSchema = this.targetSchema;

            if (sourceSchema == null || sourceSchema.isEmpty()) {
                sourceSchema = sourceDialect.currentSchema(sourceSqlUtils);
                if (sourceSchema == null || sourceSchema.isEmpty()) {
                    throw new IllegalArgumentException(
                            "Source schema is not specified and cannot be determined from the datasource");
                }
            }

            if (targetSchema == null || targetSchema.isEmpty()) {
                targetSchema = targetDialect.currentSchema(targetSqlUtils);
                if (targetSchema == null || targetSchema.isEmpty()) {
                    throw new IllegalArgumentException(
                            "Target schema is not specified and cannot be determined from the datasource");
                }
            }

            // Check if schemas exist
            if (!sourceDialect.schemaExists(sourceSqlUtils, sourceSchema)) {
                throw new IllegalArgumentException("Source schema '" + sourceSchema + "' does not exist");
            }

            if (!targetDialect.schemaExists(targetSqlUtils, targetSchema)) {
                throw new IllegalArgumentException("Target schema '" + targetSchema + "' does not exist");
            }

            switch (type.toLowerCase()) {
                case "table":
                    // 表级别的比对两个方言都能做
                    compareTables(sourceSqlUtils, targetSqlUtils, sourceSchema, targetSchema);
                    break;
                case "view":
                    if (!requireMySql("view", sourceDialect, targetDialect)) {
                        return 1;
                    }
                    compareViews(sourceSqlUtils, targetSqlUtils, sourceSchema, targetSchema);
                    break;
                case "procedure":
                case "function":
                    if (!requireMySql(type, sourceDialect, targetDialect)) {
                        return 1;
                    }
                    compareRoutines(sourceSqlUtils, targetSqlUtils, sourceSchema, targetSchema);
                    break;
                case "trigger":
                    if (!requireMySql("trigger", sourceDialect, targetDialect)) {
                        return 1;
                    }
                    compareTriggers(sourceSqlUtils, targetSqlUtils, sourceSchema, targetSchema);
                    break;
                case "event":
                    if (!requireMySql("event", sourceDialect, targetDialect)) {
                        return 1;
                    }
                    compareEvents(sourceSqlUtils, targetSqlUtils, sourceSchema, targetSchema);
                    break;
                default:
                    System.err.println("Unsupported object type: " + type);
                    return 1;
            }

            return 0;
        } catch (Exception e) {
            System.err.println("Error comparing schemas: " + e.getMessage());
            log.error(e.getMessage(), e);
            return 1;
        }
    }

    /**
     * 视图、存储过程、函数、触发器、事件只有 MySQL 有 SHOW CREATE 的等价实现。
     *
     * @return true = 可以比;false = 已经打印了提示,调用方该退出
     */
    private boolean requireMySql(String type, Dialect sourceDialect, Dialect targetDialect) {
        if (sourceDialect.supportsSchemaDdl() && targetDialect.supportsSchemaDdl()) {
            return true;
        }
        System.err.println("schema-diff --type " + type + " 目前只支持 MySQL,源数据源 " + sourceDatasource + " 是 "
                + sourceDialect.name() + ",目标数据源 " + targetDatasource + " 是 " + targetDialect.name()
                + ";PostgreSQL 没有 SHOW CREATE 这类语句的等价实现。");
        return false;
    }

    private void compareTables(
            SqlUtils sourceSqlUtils, SqlUtils targetSqlUtils, String sourceSchema, String targetSchema)
            throws Exception {
        Dialect sourceDialect = Dialects.of(sourceSqlUtils);
        Dialect targetDialect = Dialects.of(targetSqlUtils);

        Set<String> sourceTables = new LinkedHashSet<>(sourceDialect.tableNames(sourceSqlUtils, sourceSchema));
        Set<String> targetTables = new LinkedHashSet<>(targetDialect.tableNames(targetSqlUtils, targetSchema));

        log.info("Source tables count: {}, target tables count: {}", sourceTables.size(), targetTables.size());

        // Find differences
        Set<String> onlyInSource = new LinkedHashSet<>(sourceTables);
        onlyInSource.removeAll(targetTables);

        Set<String> onlyInTarget = new LinkedHashSet<>(targetTables);
        onlyInTarget.removeAll(sourceTables);

        Set<String> inBoth = new LinkedHashSet<>(sourceTables);
        inBoth.retainAll(targetTables);

        log.info(
                "Tables only in source count: {}, only in target count: {}, in both count: {}",
                onlyInSource.size(),
                onlyInTarget.size(),
                inBoth.size());

        List<Block> blocks = new ArrayList<>();

        // 只在源库的表 -> 建表语句
        for (String table : onlyInSource) {
            Block block = new Block();
            block.statements.add(withSemicolon(sourceDialect.ddl(sourceSqlUtils, sourceSchema, table)));
            blocks.add(block);
        }

        // 只在目标库的表 -> 删表语句
        if (!onlyInTarget.isEmpty()) {
            if (includeDrop) {
                Block block = new Block();
                for (String table : onlyInTarget) {
                    block.statements.add(withSemicolon(targetDialect.dropTable(targetSchema, table)));
                }
                blocks.add(block);
            } else {
                log.info("(Drop statements not included. Use --drop to include them.)");
            }
        }

        // 两边都有的表 -> 比字段
        for (String table : inBoth) {
            Block block = diffTable(
                    sourceDialect, targetDialect, sourceSqlUtils, targetSqlUtils, sourceSchema, targetSchema, table);
            if (block != null) {
                blocks.add(block);
            }
        }

        if ("text".equals(format)) {
            for (Block block : blocks) {
                for (String comment : block.comments) {
                    System.out.println(comment);
                }
                for (String statement : block.statements) {
                    System.out.println(statement);
                }
                System.out.println();
            }
        } else {
            // JSON 模式只收能执行的语句,注释不进 JSON
            List<String> statements = new ArrayList<>();
            for (Block block : blocks) {
                statements.addAll(block.statements);
            }
            Gson gson = new GsonBuilder().setPrettyPrinting().create();
            System.out.println(gson.toJson(statements));
        }
    }

    /**
     * 两边都有的表:比字段,给出加字段/删字段/改字段的语句。
     *
     * @return 没有差异时返回 null
     */
    private Block diffTable(
            Dialect sourceDialect,
            Dialect targetDialect,
            SqlUtils sourceSqlUtils,
            SqlUtils targetSqlUtils,
            String sourceSchema,
            String targetSchema,
            String table)
            throws Exception {
        Map<String, Map<String, Object>> sourceColumns =
                columnsByName(sourceDialect.describe(sourceSqlUtils, sourceSchema, table));
        Map<String, Map<String, Object>> targetColumns =
                columnsByName(targetDialect.describe(targetSqlUtils, targetSchema, table));

        List<String> statements = new ArrayList<>();
        List<String> comments = new ArrayList<>();

        // Columns only in source - ADD COLUMN statements
        for (Map.Entry<String, Map<String, Object>> entry : sourceColumns.entrySet()) {
            if (!targetColumns.containsKey(entry.getKey())) {
                statements.add(withSemicolon(targetDialect.addColumn(targetSchema, table, entry.getValue())));
            }
        }

        // Columns only in target - DROP COLUMN statements
        for (String name : targetColumns.keySet()) {
            if (!sourceColumns.containsKey(name)) {
                statements.add(withSemicolon(targetDialect.dropColumn(targetSchema, table, name)));
            }
        }

        // Columns in both - compare properties
        for (Map.Entry<String, Map<String, Object>> entry : sourceColumns.entrySet()) {
            String name = entry.getKey();
            Map<String, Object> source = entry.getValue();
            Map<String, Object> target = targetColumns.get(name);
            if (target == null) {
                continue;
            }
            if (columnDiffers(source, target)) {
                // 目标库现在的是 current,源库的是 desired
                for (String statement : targetDialect.alterColumn(targetSchema, table, name, target, source)) {
                    statements.add(withSemicolon(statement));
                }
            }
            // 主键/唯一索引靠约束,ALTER COLUMN 改不了,单独提一句
            String sourceKey = text(source, "key");
            String targetKey = text(target, "key");
            if (!sourceKey.equals(targetKey)) {
                comments.add("-- 字段 " + name + " 的索引不一致(源:" + keyLabel(sourceKey) + ",目标:" + keyLabel(targetKey)
                        + "),约束要另外用 ALTER TABLE ... ADD/DROP CONSTRAINT 处理");
            }
        }

        if (statements.isEmpty() && comments.isEmpty()) {
            return null;
        }

        Block block = new Block();
        block.comments.add("-- Differences for table: " + table);
        block.comments.addAll(comments);
        block.statements.addAll(statements);
        return block;
    }

    /**
     * 两个字段的属性有没有不一样。
     *
     * <p>比的是列定义能表达的那些:类型、可空、默认值、extra、注释。
     * 字符集/排序规则只有两边都有这个概念时才比(MySQL 有,PG 没有)。
     */
    private boolean columnDiffers(Map<String, Object> source, Map<String, Object> target) {
        for (String property : COLUMN_PROPERTIES) {
            if (!Objects.equals(comparable(source, property), comparable(target, property))) {
                return true;
            }
        }
        String sourceCharset = text(source, "charset");
        String targetCharset = text(target, "charset");
        if (!sourceCharset.isEmpty() && !targetCharset.isEmpty()) {
            if (!sourceCharset.equals(targetCharset)) {
                return true;
            }
            if (!text(source, "collation").equals(text(target, "collation"))) {
                return true;
            }
        }
        return false;
    }

    /**
     * 取一个属性拿来比。
     *
     * <p>默认值要区分"没有默认值"(null)和"默认值就是空串"(""),
     * 其余的 null 当空串看(PG 的注释是 null,MySQL 是空串)。
     */
    private Object comparable(Map<String, Object> row, String property) {
        Object value = Values.cell(row, property);
        if ("default".equals(property)) {
            return value;
        }
        return value == null ? "" : value;
    }

    /** 补分号 —— 已经有就别再补,免得出现 ";;" */
    private String withSemicolon(String statement) {
        if (statement == null) {
            return null;
        }
        String s = statement.trim();
        return s.endsWith(";") ? s : s + ";";
    }

    /** 取一个属性,取不到当空串 */
    private String text(Map<String, Object> row, String property) {
        Object value = Values.cell(row, property);
        return value == null ? "" : String.valueOf(value);
    }

    /** 索引类型在提示里怎么写 */
    private String keyLabel(String key) {
        return key == null || key.isEmpty() ? "无" : key;
    }

    /** describe 给的字段列表,按字段名建个索引 */
    @SuppressWarnings("unchecked")
    private Map<String, Map<String, Object>> columnsByName(Map<String, Object> structure) {
        Map<String, Map<String, Object>> columns = new LinkedHashMap<>();
        Object list = structure.get("columns");
        if (!(list instanceof List)) {
            return columns;
        }
        for (Object item : (List<?>) list) {
            if (item instanceof Map) {
                Map<String, Object> column = (Map<String, Object>) item;
                String name = Values.cellStr(column, "name");
                if (name != null) {
                    columns.put(name, column);
                }
            }
        }
        return columns;
    }

    private void compareViews(
            SqlUtils sourceSqlUtils, SqlUtils targetSqlUtils, String sourceSchema, String targetSchema)
            throws Exception {
        // Get views from source
        List<Map<String, String>> sourceViews = getViews(sourceSqlUtils, sourceSchema);
        Set<String> sourceViewNames =
                sourceViews.stream().map(view -> view.get("TABLE_NAME")).collect(Collectors.toSet());

        // Get views from target
        List<Map<String, String>> targetViews = getViews(targetSqlUtils, targetSchema);
        Set<String> targetViewNames =
                targetViews.stream().map(view -> view.get("TABLE_NAME")).collect(Collectors.toSet());

        // Find differences
        Set<String> onlyInSource = new HashSet<>(sourceViewNames);
        onlyInSource.removeAll(targetViewNames);

        Set<String> onlyInTarget = new HashSet<>(targetViewNames);
        onlyInTarget.removeAll(sourceViewNames);

        // For JSON format, collect all SQL statements in a single list
        List<String> allSqlStatements = new ArrayList<>();

        // Output results in text format
        if ("text".equals(format)) {
            // Handle views only in source - generate CREATE statements
            if (!onlyInSource.isEmpty()) {
                log.info("=== Views only in source ({}) ===", sourceSchema);
                for (String viewName : onlyInSource) {
                    String createStatement = getCreateViewStatement(sourceSqlUtils, sourceSchema, viewName);
                    System.out.println(createStatement + ";");
                    System.out.println();
                }
            }

            // Handle views only in target - generate DROP statements
            if (!onlyInTarget.isEmpty()) {
                log.info("=== Views only in target ({}) ===", targetSchema);
                if (includeDrop) {
                    for (String viewName : onlyInTarget) {
                        System.out.println("DROP VIEW `" + viewName + "`;");
                    }
                } else {
                    log.info("(Drop statements not included. Use --drop to include them.)");
                }
                System.out.println();
            }

            if (onlyInSource.isEmpty() && onlyInTarget.isEmpty()) {
                log.info("=== No view differences found between source and target schemas ===");
            }
        } else {
            // JSON format - return array of SQL statements directly
            // Handle views only in source - generate CREATE statements
            if (!onlyInSource.isEmpty()) {
                for (String viewName : onlyInSource) {
                    String createStatement = getCreateViewStatement(sourceSqlUtils, sourceSchema, viewName);
                    allSqlStatements.add(createStatement + ";");
                }
            }

            // Handle views only in target - generate DROP statements
            if (!onlyInTarget.isEmpty()) {
                if (includeDrop) {
                    for (String viewName : onlyInTarget) {
                        allSqlStatements.add("DROP VIEW `" + viewName + "`;");
                    }
                }
            }

            // Output JSON as array of SQL statements
            Gson gson = new GsonBuilder().setPrettyPrinting().create();
            System.out.println(gson.toJson(allSqlStatements));
        }
    }

    private void compareRoutines(
            SqlUtils sourceSqlUtils, SqlUtils targetSqlUtils, String sourceSchema, String targetSchema)
            throws Exception {
        // Get routines from source
        List<Map<String, String>> sourceRoutines = getRoutines(sourceSqlUtils, sourceSchema, type);
        Set<String> sourceRoutineNames = sourceRoutines.stream()
                .map(routine -> routine.get("ROUTINE_NAME"))
                .collect(Collectors.toSet());

        // Get routines from target
        List<Map<String, String>> targetRoutines = getRoutines(targetSqlUtils, targetSchema, type);
        Set<String> targetRoutineNames = targetRoutines.stream()
                .map(routine -> routine.get("ROUTINE_NAME"))
                .collect(Collectors.toSet());

        // Find differences
        Set<String> onlyInSource = new HashSet<>(sourceRoutineNames);
        onlyInSource.removeAll(targetRoutineNames);

        Set<String> onlyInTarget = new HashSet<>(targetRoutineNames);
        onlyInTarget.removeAll(sourceRoutineNames);

        // For JSON format, collect all SQL statements in a single list
        List<String> allSqlStatements = new ArrayList<>();

        // Output results in text format
        if ("text".equals(format)) {
            // Handle routines only in source - generate CREATE statements
            if (!onlyInSource.isEmpty()) {
                log.info("=== {}s only in source ({}) ===", type, sourceSchema);
                for (String routineName : onlyInSource) {
                    String createStatement = getCreateRoutineStatement(sourceSqlUtils, sourceSchema, routineName, type);
                    System.out.println(createStatement + ";");
                    System.out.println();
                }
            }

            // Handle routines only in target - generate DROP statements
            if (!onlyInTarget.isEmpty()) {
                log.info("=== {}s only in target ({}) ===", type, targetSchema);
                if (includeDrop) {
                    for (String routineName : onlyInTarget) {
                        System.out.println("DROP " + type.toUpperCase() + " `" + routineName + "`;");
                    }
                } else {
                    log.info("(Drop statements not included. Use --drop to include them.)");
                }
                System.out.println();
            }

            if (onlyInSource.isEmpty() && onlyInTarget.isEmpty()) {
                log.info("=== No {} differences found between source and target schemas ===", type);
            }
        } else {
            // JSON format - return array of SQL statements directly
            // Handle routines only in source - generate CREATE statements
            if (!onlyInSource.isEmpty()) {
                for (String routineName : onlyInSource) {
                    String createStatement = getCreateRoutineStatement(sourceSqlUtils, sourceSchema, routineName, type);
                    allSqlStatements.add(createStatement + ";");
                }
            }

            // Handle routines only in target - generate DROP statements
            if (!onlyInTarget.isEmpty()) {
                if (includeDrop) {
                    for (String routineName : onlyInTarget) {
                        allSqlStatements.add("DROP " + type.toUpperCase() + " `" + routineName + "`;");
                    }
                }
            }

            // Output JSON as array of SQL statements
            Gson gson = new GsonBuilder().setPrettyPrinting().create();
            System.out.println(gson.toJson(allSqlStatements));
        }
    }

    private void compareTriggers(
            SqlUtils sourceSqlUtils, SqlUtils targetSqlUtils, String sourceSchema, String targetSchema)
            throws Exception {
        // Get triggers from source
        List<Map<String, String>> sourceTriggers = getTriggers(sourceSqlUtils, sourceSchema);
        Set<String> sourceTriggerNames = sourceTriggers.stream()
                .map(trigger -> trigger.get("TRIGGER_NAME"))
                .collect(Collectors.toSet());

        // Get triggers from target
        List<Map<String, String>> targetTriggers = getTriggers(targetSqlUtils, targetSchema);
        Set<String> targetTriggerNames = targetTriggers.stream()
                .map(trigger -> trigger.get("TRIGGER_NAME"))
                .collect(Collectors.toSet());

        // Find differences
        Set<String> onlyInSource = new HashSet<>(sourceTriggerNames);
        onlyInSource.removeAll(targetTriggerNames);

        Set<String> onlyInTarget = new HashSet<>(targetTriggerNames);
        onlyInTarget.removeAll(sourceTriggerNames);

        // For JSON format, collect all SQL statements in a single list
        List<String> allSqlStatements = new ArrayList<>();

        // Output results in text format
        if ("text".equals(format)) {
            // Handle triggers only in source - generate CREATE statements
            if (!onlyInSource.isEmpty()) {
                log.info("=== Triggers only in source ({}) ===", sourceSchema);
                for (String triggerName : onlyInSource) {
                    String createStatement = getCreateTriggerStatement(sourceSqlUtils, sourceSchema, triggerName);
                    System.out.println(createStatement + ";");
                    System.out.println();
                }
            }

            // Handle triggers only in target - generate DROP statements
            if (!onlyInTarget.isEmpty()) {
                log.info("=== Triggers only in target ({}) ===", targetSchema);
                if (includeDrop) {
                    for (String triggerName : onlyInTarget) {
                        System.out.println("DROP TRIGGER `" + triggerName + "`;");
                    }
                } else {
                    log.info("(Drop statements not included. Use --drop to include them.)");
                }
                System.out.println();
            }

            if (onlyInSource.isEmpty() && onlyInTarget.isEmpty()) {
                log.info("=== No trigger differences found between source and target schemas ===");
            }
        } else {
            // JSON format - return array of SQL statements directly
            // Handle triggers only in source - generate CREATE statements
            if (!onlyInSource.isEmpty()) {
                for (String triggerName : onlyInSource) {
                    String createStatement = getCreateTriggerStatement(sourceSqlUtils, sourceSchema, triggerName);
                    allSqlStatements.add(createStatement + ";");
                }
            }

            // Handle triggers only in target - generate DROP statements
            if (!onlyInTarget.isEmpty()) {
                if (includeDrop) {
                    for (String triggerName : onlyInTarget) {
                        allSqlStatements.add("DROP TRIGGER `" + triggerName + "`;");
                    }
                }
            }

            // Output JSON as array of SQL statements
            Gson gson = new GsonBuilder().setPrettyPrinting().create();
            System.out.println(gson.toJson(allSqlStatements));
        }
    }

    private void compareEvents(
            SqlUtils sourceSqlUtils, SqlUtils targetSqlUtils, String sourceSchema, String targetSchema)
            throws Exception {
        // Get events from source
        List<Map<String, String>> sourceEvents = getEvents(sourceSqlUtils, sourceSchema);
        Set<String> sourceEventNames =
                sourceEvents.stream().map(event -> event.get("EVENT_NAME")).collect(Collectors.toSet());

        // Get events from target
        List<Map<String, String>> targetEvents = getEvents(targetSqlUtils, targetSchema);
        Set<String> targetEventNames =
                targetEvents.stream().map(event -> event.get("EVENT_NAME")).collect(Collectors.toSet());

        // Find differences
        Set<String> onlyInSource = new HashSet<>(sourceEventNames);
        onlyInSource.removeAll(targetEventNames);

        Set<String> onlyInTarget = new HashSet<>(targetEventNames);
        onlyInTarget.removeAll(sourceEventNames);

        // For JSON format, collect all SQL statements in a single list
        List<String> allSqlStatements = new ArrayList<>();

        // Output results in text format
        if ("text".equals(format)) {
            // Handle events only in source - generate CREATE statements
            if (!onlyInSource.isEmpty()) {
                log.info("=== Events only in source ({}) ===", sourceSchema);
                for (String eventName : onlyInSource) {
                    String createStatement = getCreateEventStatement(sourceSqlUtils, sourceSchema, eventName);
                    System.out.println(createStatement + ";");
                    System.out.println();
                }
            }

            // Handle events only in target - generate DROP statements
            if (!onlyInTarget.isEmpty()) {
                log.info("=== Events only in target ({}) ===", targetSchema);
                if (includeDrop) {
                    for (String eventName : onlyInTarget) {
                        System.out.println("DROP EVENT `" + eventName + "`;");
                    }
                } else {
                    log.info("(Drop statements not included. Use --drop to include them.)");
                }
                System.out.println();
            }

            if (onlyInSource.isEmpty() && onlyInTarget.isEmpty()) {
                log.info("=== No event differences found between source and target schemas ===");
            }
        } else {
            // JSON format - return array of SQL statements directly
            // Handle events only in source - generate CREATE statements
            if (!onlyInSource.isEmpty()) {
                for (String eventName : onlyInSource) {
                    String createStatement = getCreateEventStatement(sourceSqlUtils, sourceSchema, eventName);
                    allSqlStatements.add(createStatement + ";");
                }
            }

            // Handle events only in target - generate DROP statements
            if (!onlyInTarget.isEmpty()) {
                if (includeDrop) {
                    for (String eventName : onlyInTarget) {
                        allSqlStatements.add("DROP EVENT `" + eventName + "`;");
                    }
                }
            }

            // Output JSON as array of SQL statements
            Gson gson = new GsonBuilder().setPrettyPrinting().create();
            System.out.println(gson.toJson(allSqlStatements));
        }
    }

    private String getCreateViewStatement(SqlUtils sqlUtils, String schema, String viewName) throws Exception {
        String sql = "SHOW CREATE VIEW `" + schema + "`.`" + viewName + "`";
        List<String> result = sqlUtils.sql(sql).queryRowList(String.class);
        if (result != null && !result.isEmpty()) {
            ONode o = ONode.ofJson(result.get(0));
            return o.get("Create View").getString();
        }
        return "-- Could not retrieve CREATE statement for view " + viewName;
    }

    private String getCreateRoutineStatement(SqlUtils sqlUtils, String schema, String routineName, String routineType)
            throws Exception {
        String sql = "SHOW CREATE " + routineType.toUpperCase() + " `" + schema + "`.`" + routineName + "`";
        List<String> result = sqlUtils.sql(sql).queryRowList(String.class);
        if (result != null && !result.isEmpty()) {
            ONode o = ONode.ofJson(result.get(0));
            return o.get("Create " + routineType.substring(0, 1).toUpperCase() + routineType.substring(1))
                    .getString();
        }
        return "-- Could not retrieve CREATE statement for " + routineType + " " + routineName;
    }

    private String getCreateTriggerStatement(SqlUtils sqlUtils, String schema, String triggerName) throws Exception {
        String sql = "SHOW CREATE TRIGGER `" + schema + "`.`" + triggerName + "`";
        List<String> result = sqlUtils.sql(sql).queryRowList(String.class);
        if (result != null && !result.isEmpty()) {
            ONode o = ONode.ofJson(result.get(0));
            return o.get("SQL Original Statement").getString();
        }
        return "-- Could not retrieve CREATE statement for trigger " + triggerName;
    }

    private String getCreateEventStatement(SqlUtils sqlUtils, String schema, String eventName) throws Exception {
        String sql = "SHOW CREATE EVENT `" + schema + "`.`" + eventName + "`";
        List<String> result = sqlUtils.sql(sql).queryRowList(String.class);
        if (result != null && !result.isEmpty()) {
            ONode o = ONode.ofJson(result.get(0));
            return o.get("Create Event").getString();
        }
        return "-- Could not retrieve CREATE statement for event " + eventName;
    }

    private List<Map<String, String>> getViews(SqlUtils sqlUtils, String schema) throws Exception {
        String sql = "SELECT TABLE_NAME, TABLE_SCHEMA FROM information_schema.VIEWS";
        if (schema != null && !schema.isEmpty()) {
            sql += " WHERE TABLE_SCHEMA = '" + schema + "'";
        } else {
            sql += " WHERE TABLE_SCHEMA NOT IN ('information_schema', 'performance_schema', 'mysql', 'sys')";
        }

        List<String> result = sqlUtils.sql(sql).queryRowList(String.class);
        return parseResult(result);
    }

    private List<Map<String, String>> getRoutines(SqlUtils sqlUtils, String schema, String routineType)
            throws Exception {
        String sql = "SELECT ROUTINE_NAME FROM information_schema.ROUTINES" + " WHERE ROUTINE_TYPE = '"
                + routineType.toUpperCase() + "'";
        if (schema != null && !schema.isEmpty()) {
            sql += " AND ROUTINE_SCHEMA = '" + schema + "'";
        } else {
            sql += " AND ROUTINE_SCHEMA NOT IN ('information_schema', 'performance_schema', 'mysql', 'sys')";
        }

        List<String> result = sqlUtils.sql(sql).queryRowList(String.class);
        return parseResult(result);
    }

    private List<Map<String, String>> getTriggers(SqlUtils sqlUtils, String schema) throws Exception {
        String sql = "SELECT TRIGGER_NAME FROM information_schema.TRIGGERS";
        if (schema != null && !schema.isEmpty()) {
            sql += " WHERE TRIGGER_SCHEMA = '" + schema + "'";
        } else {
            sql += " WHERE TRIGGER_SCHEMA NOT IN ('information_schema', 'performance_schema', 'mysql', 'sys')";
        }

        List<String> result = sqlUtils.sql(sql).queryRowList(String.class);
        return parseResult(result);
    }

    private List<Map<String, String>> getEvents(SqlUtils sqlUtils, String schema) throws Exception {
        String sql = "SELECT EVENT_NAME FROM information_schema.EVENTS";
        if (schema != null && !schema.isEmpty()) {
            sql += " WHERE EVENT_SCHEMA = '" + schema + "'";
        } else {
            sql += " WHERE EVENT_SCHEMA NOT IN ('information_schema', 'performance_schema', 'mysql', 'sys')";
        }

        List<String> result = sqlUtils.sql(sql).queryRowList(String.class);
        return parseResult(result);
    }

    private List<Map<String, String>> parseResult(List<String> result) {
        List<Map<String, String>> parsed = new ArrayList<>();
        if (result == null || result.isEmpty()) {
            return parsed;
        }
        for (String row : result) {
            if (row != null && !row.trim().isEmpty()) {
                try {
                    ONode o = ONode.ofJson(row);
                    Map<String, String> map = new HashMap<>();
                    // 使用 forEach 遍历 ONode 对象的所有键值对

                    o.getObject().forEach((k, v) -> {
                        map.put(k, v.getString());
                    });
                    parsed.add(map);
                } catch (Exception e) {
                    System.err.println("Error parsing row: " + row + ", error: " + e.getMessage());
                }
            }
        }
        return parsed;
    }

    // Removed outputResult method as we now output JSON directly as an array of SQL statements

    /**
     * 一块输出:注释行 + SQL 语句。
     *
     * <p>text 模式原样打印,json 模式只收能执行的语句。
     */
    private static final class Block {
        final List<String> comments = new ArrayList<>();
        final List<String> statements = new ArrayList<>();
    }
}
