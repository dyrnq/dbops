package com.dyrnq.dbops.aot;

import com.dyrnq.dbops.Main;
import org.noear.solon.annotation.Component;
import org.noear.solon.aot.RuntimeNativeMetadata;
import org.noear.solon.aot.RuntimeNativeRegistrar;
import org.noear.solon.aot.hint.MemberCategory;
import org.noear.solon.core.AppContext;
import picocli.CommandLine;

/**
 * native-image 构建期的元数据注册。
 *
 * <p>solon-aot 会自动采集 Solon 插件与 Bean 的元信息，但下面这几类属于“由用户配置驱动”的反射，
 * 构建期无法预知，必须手工登记，否则 native 镜像会在运行时报 ClassNotFoundException / NoSuchMethodException：
 *
 * <ul>
 *   <li>数据源实现类 —— 由配置 {@code solon.dataSources.<name>.class} 指定（默认 HikariDataSource），
 *       Solon 内部走 {@code Class.forName} / {@code ClassUtil.loadClass} 反射创建</li>
 *   <li>JDBC 驱动 —— 由配置 {@code solon.dataSources.<name>.driverClassName} 指定，同样是反射加载</li>
 *   <li>picocli 子命令 —— picocli 反射创建子命令对象（无参构造）并反射回填 {@code @Option} 字段</li>
 * </ul>
 *
 * @author dyrnq
 */
@Component
public class DbopsRuntimeNativeRegistrar implements RuntimeNativeRegistrar {
    @Override
    public void register(AppContext context, RuntimeNativeMetadata metadata) {
        // 数据源实现类：Solon 按 class 配置反射创建实例，并回填 jdbcUrl/username/password 等属性
        metadata.registerReflection(
                "com.zaxxer.hikari.HikariDataSource",
                MemberCategory.INVOKE_DECLARED_CONSTRUCTORS,
                MemberCategory.INVOKE_PUBLIC_METHODS,
                MemberCategory.INVOKE_DECLARED_METHODS,
                MemberCategory.DECLARED_FIELDS,
                MemberCategory.PUBLIC_FIELDS);

        // JDBC 驱动：由 driverClassName 配置反射加载
        metadata.registerReflection(
                "com.mysql.cj.jdbc.Driver",
                MemberCategory.INVOKE_DECLARED_CONSTRUCTORS,
                MemberCategory.INVOKE_PUBLIC_METHODS);
        metadata.registerReflection(
                "org.postgresql.Driver",
                MemberCategory.INVOKE_DECLARED_CONSTRUCTORS,
                MemberCategory.INVOKE_PUBLIC_METHODS);

        // picocli 子命令
        registerPicocliCommands(metadata);

        // 说明：classpath 资源(app.yml / templates/*.tpl)已由 solon-aot 默认生成的 resource-config 覆盖，
        //      这里只补 solon-aot 无法预知的“配置驱动型”反射。
    }

    /**
     * 登记 picocli 的子命令类。
     *
     * <p>子命令清单直接取自 {@link Main} 上的 {@code @Command(subcommands = ...)}，
     * 以后加了新子命令不用改这里。
     *
     * <p>登记的成员：picocli 反射调用无参构造创建子命令对象，
     * 再用 {@code Field.get/set} 回填 {@code @Option} 字段；
     * 少了登记，native 镜像里会报 {@code NoSuchMethodException: ...<init>()}。
     */
    private void registerPicocliCommands(RuntimeNativeMetadata metadata) {
        CommandLine.Command command = Main.class.getAnnotation(CommandLine.Command.class);
        if (command == null) {
            return;
        }

        for (Class<?> subcommand : command.subcommands()) {
            metadata.registerReflection(
                    subcommand, MemberCategory.INVOKE_DECLARED_CONSTRUCTORS, MemberCategory.DECLARED_FIELDS);

            // @Option 字段可能声明在父类里(CommonOptions)，逐层登记
            for (Class<?> parent = subcommand.getSuperclass();
                    parent != null && parent != Object.class;
                    parent = parent.getSuperclass()) {
                metadata.registerReflection(parent, MemberCategory.DECLARED_FIELDS);
            }
        }
    }
}
