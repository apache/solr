/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.solr.cli

import com.charleskorn.kaml.YamlException
import com.github.ajalt.clikt.command.main
import com.github.ajalt.clikt.completion.SuspendingCompletionCommand
import com.github.ajalt.clikt.core.context
import com.github.ajalt.clikt.core.subcommands
import io.github.oshai.kotlinlogging.KotlinLoggingConfiguration
import kotlin.system.exitProcess
import org.apache.solr.cli.instance.STOP_SIGNAL_KEY
import org.apache.solr.cli.instance.StopSignal
import org.apache.solr.cli.platform.PlatformServices
import org.apache.solr.cli.platform.platformServices
import org.apache.solr.cli.settings.CliSettings
import org.apache.solr.cli.commands.ApiCommand
import org.apache.solr.cli.commands.AssertCommand
import org.apache.solr.cli.commands.AuthCommand
import org.apache.solr.cli.commands.auth.RoleCommand
import org.apache.solr.cli.commands.auth.RoleGrantCommand
import org.apache.solr.cli.commands.auth.RoleRevokeCommand
import org.apache.solr.cli.commands.auth.UserAddCommand
import org.apache.solr.cli.commands.auth.UserCommand
import org.apache.solr.cli.commands.auth.UserListCommand
import org.apache.solr.cli.commands.auth.UserPasswdCommand
import org.apache.solr.cli.commands.auth.UserRemoveCommand
import org.apache.solr.cli.commands.CreateCommand
import org.apache.solr.cli.commands.DeleteCommand
import org.apache.solr.cli.commands.ExampleCommand
import org.apache.solr.cli.commands.ExportCommand
import org.apache.solr.cli.commands.HealthCheckCommand
import org.apache.solr.cli.commands.PackageCommand
import org.apache.solr.cli.commands.auth.DisableCommand
import org.apache.solr.cli.commands.auth.EnableCommand
import org.apache.solr.cli.commands.packages.AddKeyCommand
import org.apache.solr.cli.commands.packages.AddRepoCommand
import org.apache.solr.cli.commands.packages.DeployCommand
import org.apache.solr.cli.commands.packages.InstallCommand
import org.apache.solr.cli.commands.packages.ListAvailableCommand
import org.apache.solr.cli.commands.packages.ListDeployedCommand
import org.apache.solr.cli.commands.packages.ListInstalledCommand
import org.apache.solr.cli.commands.packages.UndeployCommand
import org.apache.solr.cli.commands.packages.UninstallCommand
import org.apache.solr.cli.commands.PostCommand
import org.apache.solr.cli.commands.PostLogsCommand
import org.apache.solr.cli.commands.RestartCommand
import org.apache.solr.cli.commands.UpgradeCommand
import org.apache.solr.cli.commands.ServiceCommand
import org.apache.solr.cli.commands.service.LaunchdInstallCommand
import org.apache.solr.cli.commands.service.LaunchdUninstallCommand
import org.apache.solr.cli.commands.SnapshotCommand
import org.apache.solr.cli.commands.backup.BackupCommand
import org.apache.solr.cli.commands.backup.BackupCreateCommand
import org.apache.solr.cli.commands.backup.BackupDeleteCommand
import org.apache.solr.cli.commands.backup.BackupListCommand
import org.apache.solr.cli.commands.backup.BackupRestoreCommand
import org.apache.solr.cli.commands.SolrCommand
import org.apache.solr.cli.commands.StartCommand
import org.apache.solr.cli.commands.DoctorCommand
import org.apache.solr.cli.commands.LogsCommand
import org.apache.solr.cli.commands.StatusCommand
import org.apache.solr.cli.commands.TlsCommand
import org.apache.solr.cli.commands.TlsCreateCommand
import org.apache.solr.cli.commands.TlsImportCaCommand
import org.apache.solr.cli.commands.TlsInfoCommand
import org.apache.solr.cli.commands.StopCommand
import org.apache.solr.cli.commands.StreamCommand
import org.apache.solr.cli.commands.VersionCommand
import org.apache.solr.cli.commands.ZookeeperCommand
import org.apache.solr.cli.commands.zookeeper.ClusterCommand
import org.apache.solr.cli.commands.zookeeper.CopyCommand
import org.apache.solr.cli.commands.zookeeper.DownloadCommand
import org.apache.solr.cli.commands.zookeeper.ListCommand
import org.apache.solr.cli.commands.zookeeper.MakeRootCommand
import org.apache.solr.cli.commands.zookeeper.MoveCommand
import org.apache.solr.cli.commands.zookeeper.RemoveCommand
import org.apache.solr.cli.commands.zookeeper.UpdateAclsCommand
import org.apache.solr.cli.commands.zookeeper.UploadCommand
import org.apache.solr.cli.commands.config.CollectionConfigCommand
import org.apache.solr.cli.commands.config.ConfigCommand
import org.apache.solr.cli.commands.config.CheckCommand as ConfigCheckCommand
import org.apache.solr.cli.commands.config.MigrateCommand as ConfigMigrateCommand
import org.apache.solr.cli.commands.config.SchemaCommand as ConfigSchemaCommand
import org.apache.solr.cli.commands.config.ShowCommand as ConfigShowCommand
import org.apache.solr.cli.commands.service.InstallCommand as ServiceInstallCommand
import org.apache.solr.cli.commands.service.UninstallCommand as ServiceUninstallCommand
import org.apache.solr.cli.commands.snapshot.CreateCommand as SnapshotCreateCommand
import org.apache.solr.cli.commands.snapshot.DeleteCommand as SnapshotDeleteCommand
import org.apache.solr.cli.commands.snapshot.DescribeCommand as SnapshotDescribeCommand
import org.apache.solr.cli.commands.snapshot.ExportCommand as SnapshotExportCommand
import org.apache.solr.cli.commands.snapshot.ListCommand as SnapshotListCommand

/**
 * The complete command tree; `service` only [withService], by default where [platform] has
 * systemd or launchd, and for a launchd agent if [launchd]. A fresh tree is needed for every run,
 * commands hold parsed state.
 */
fun solrCommand(
    platform: PlatformServices = platformServices(),
    withService: Boolean = platform.serviceHost != null || platform.launchdHost != null,
    launchd: Boolean = platform.serviceHost == null && platform.launchdHost != null,
): SolrCommand = SolrCommand()
    .subcommands(
        VersionCommand(),
        StartCommand()
            .subcommands(
                ExampleCommand(),
            ),
        RestartCommand(),
        UpgradeCommand(),
        StopCommand(),
        HealthCheckCommand(),
        StatusCommand(),
        LogsCommand(),
        DoctorCommand(),
        ApiCommand(),
        CreateCommand(),
        DeleteCommand(),
        ConfigCommand()
            .subcommands(
                ConfigShowCommand(),
                ConfigCheckCommand(),
                ConfigMigrateCommand(),
                ConfigSchemaCommand(),
                CollectionConfigCommand(),
            ),
        ZookeeperCommand()
            .subcommands(
                UploadCommand(),
                DownloadCommand(),
                RemoveCommand(),
                MoveCommand(),
                CopyCommand(),
                ListCommand(),
                MakeRootCommand(),
                UpdateAclsCommand(),
                ClusterCommand(),
            ),
        BackupCommand().subcommands(BackupCreateCommand(), BackupListCommand(), BackupRestoreCommand(), BackupDeleteCommand()),
        SnapshotCommand()
            .subcommands(
                SnapshotCreateCommand(),
                SnapshotDeleteCommand(),
                SnapshotListCommand(),
                SnapshotDescribeCommand(),
                SnapshotExportCommand(),
            ),
        AssertCommand(),
        ExportCommand(),
        PostCommand(),
        PostLogsCommand(),
        StreamCommand(),
        PackageCommand()
            .subcommands(
                AddRepoCommand(),
                AddKeyCommand(),
                ListAvailableCommand(),
                ListInstalledCommand(),
                ListDeployedCommand(),
                InstallCommand(),
                DeployCommand(),
                UndeployCommand(),
                UninstallCommand(),
            ),
        AuthCommand()
            .subcommands(
                EnableCommand(),
                DisableCommand(),
                UserCommand().subcommands(UserAddCommand(), UserListCommand(), UserPasswdCommand(), UserRemoveCommand()),
                RoleCommand().subcommands(RoleGrantCommand(), RoleRevokeCommand()),
            ),
        TlsCommand().subcommands(TlsCreateCommand(), TlsImportCaCommand(), TlsInfoCommand()),
        SuspendingCompletionCommand(
            help = "Print a tab completion script for bash, zsh or fish. In bash, for example, run: eval \"$(bin/solr completion bash)\"",
            name = "completion",
        ),
    ).apply {
        if (withService) {
            val service = ServiceCommand()
            if (launchd) {
                service.subcommands(LaunchdInstallCommand(), LaunchdUninstallCommand())
            } else {
                service.subcommands(ServiceInstallCommand(), ServiceUninstallCommand())
            }
            subcommands(service)
        }
    }

/**
 * Runs the CLI and returns the exit code instead of exiting the process, which allows tests to
 * run commands in-process.
 *
 * @param env environment variables visible to the CLI
 * @param out receives regular output, [err] receives errors
 * @param root the command tree to run; the complete one for [platform] by default
 * @param platform the operating system services commands use
 * @param stopSignal how commands ask a running Solr to stop
 */
suspend fun runCli(
    args: List<String>,
    env: Map<String, String> = System.getenv(),
    out: (String) -> Unit = { print(it) },
    err: (String) -> Unit = { System.err.print(it) },
    root: SolrCommand? = null,
    platform: PlatformServices = platformServices(),
    stopSignal: StopSignal = StopSignal(),
): Int {
    val tree = root ?: solrCommand(platform)
    var exitCode = 0
    val cliSettings = CliSettings(env)
    tree.context {
        readEnvvar = { key -> env[key]?.takeIf { it.isNotEmpty() } }
        valueSource = cliSettings
        data[CliSettings.CONTEXT_KEY] = cliSettings
        data[PlatformServices.CONTEXT_KEY] = platform
        data[STOP_SIGNAL_KEY] = stopSignal
        echoMessage = { _, message, trailingNewline, isError ->
            val text = if (trailingNewline) "$message\n" else message.toString()
            if (isError) err(text) else out(text)
        }
        exitProcess = { exitCode = it }
    }
    try {
        tree.main(credentialArguments(legacyArguments(args, err), platform, err))
    } catch (e: IllegalArgumentException) {
        return failed(e, err)
    } catch (e: IllegalStateException) {
        return failed(e, err)
    } catch (e: YamlException) {
        return failed(e, err)
    }
    return exitCode
}

/**
 * [args] with the Config API form of earlier versions, `config -c <collection> ...`, turned into
 * `config collection -c <collection> ...`, which [err] is warned about.
 */
internal fun legacyArguments(args: List<String>, err: (String) -> Unit): List<String> {
    var index = 0
    while (index < args.size && args[index].startsWith("-")) index += if (args[index] == "--config") 2 else 1
    val option = args.getOrNull(index + 1)
    if (args.getOrNull(index) != "config" || option == null || !option.startsWith("-") || option in listOf("-h", "--help")) return args
    err("Warning: 'solr config <options>' is deprecated and will be removed; use 'solr config collection <options>'.\n")
    return args.take(index + 1) + "collection" + args.drop(index + 1)
}

/**
 * [args] with the credentials of `-u`/`--credentials` completed at a terminal: a username alone
 * gets the password the user types. A password given on the command line, which other users of
 * the machine can see in the process list, is warned about at a terminal.
 */
internal fun credentialArguments(args: List<String>, platform: PlatformServices, err: (String) -> Unit): List<String> {
    if (!platform.interactive) return args
    val result = args.toMutableList()
    var index = 0
    while (index < result.size) {
        val arg = result[index]
        val (valueIndex, prefix) = when {
            arg == "--" -> break
            arg == "-u" || arg == "--credentials" -> index + 1 to ""
            arg.startsWith("--credentials=") -> index to "--credentials="
            else -> {
                index++
                continue
            }
        }
        val value = result.getOrNull(valueIndex)?.removePrefix(prefix) ?: break
        if (':' in value) {
            err("Warning: other users of this machine can see a password given on the command line. Give only the username to be asked for the password, or use solr.auth.client-config.\n")
        } else if (value.isNotEmpty()) {
            val password = platform.readPassword("Password for $value: ") ?: break
            result[valueIndex] = "$prefix$value:$password"
        }
        index = valueIndex + 1
    }
    return result
}

/** A bad setting or config file, reported as Clikt reports its own errors. */
private fun failed(e: Exception, err: (String) -> Unit): Int {
    err("Error: ${e.message}\n")
    return 1
}

suspend fun main(args: Array<String>) {
    // the banner would end up in the output of every command
    KotlinLoggingConfiguration.logStartupMessage = false
    exitProcess(runCli(args.toList()))
}
