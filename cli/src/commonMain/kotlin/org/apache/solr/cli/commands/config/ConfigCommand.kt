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

package org.apache.solr.cli.commands.config

import com.github.ajalt.clikt.command.SuspendingCliktCommand
import com.github.ajalt.clikt.core.CliktError
import com.github.ajalt.clikt.core.Context
import com.github.ajalt.clikt.parameters.arguments.argument
import com.github.ajalt.clikt.parameters.arguments.help
import com.github.ajalt.clikt.core.ProgramResult
import com.github.ajalt.clikt.parameters.options.flag
import com.github.ajalt.clikt.parameters.options.help
import com.github.ajalt.clikt.parameters.options.option
import org.apache.solr.cli.commands.CommandGroup
import org.apache.solr.cli.commands.warnAboutIgnoredConfigKeys
import org.apache.solr.cli.settings.DEFAULT_ORIGIN
import org.apache.solr.cli.settings.SettingKeys
import org.apache.solr.cli.settings.SettingValue
import org.apache.solr.cli.settings.checkSettings
import org.apache.solr.cli.settings.cliSettings
import org.apache.solr.cli.settings.displayValue
import org.apache.solr.cli.settings.settings
import kotlinx.io.buffered
import kotlinx.io.files.Path
import kotlinx.io.files.SystemFileSystem
import kotlinx.io.writeString
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import org.apache.solr.cli.settings.configFileSchema
import org.apache.solr.cli.settings.migrateIncludeFile
import org.apache.solr.cli.settings.readTextFile

/**
 * `solr config`: the CLI's own settings, from environment variables and the config file, and the
 * configuration of a collection (`config collection`).
 */
internal class ConfigCommand : CommandGroup(name = "config") {
    override fun help(context: Context) =
        "Show and check the settings of bin/solr, from environment variables and the config file, or change a collection's configuration."

    override suspend fun run() {
        // show and check report ignored keys themselves; the root command leaves them to this group
        if (currentContext.invokedSubcommand is CollectionConfigCommand) warnAboutIgnoredConfigKeys()
        super.run()
    }
}

/** Prints every setting that has a value, with the value and where it comes from. */
internal class ShowCommand : SuspendingCliktCommand(name = "show") {

    override fun help(context: Context) =
        "Print every setting that has a value, where the value comes from (an environment variable, the config file or the default), " +
            "and the config file keys passed to the nodes. Passwords and credentials are masked."

    private val onlySet by option("--only-set").help("Leave out the settings that have only their default.").flag()

    override suspend fun run() {
        val settings = settings()
        echo("Config file: " + (cliSettings().configPath ?: "none (set --config or SOLR_CONFIG)"))
        val rows = SettingKeys.all.mapNotNull { key -> settings.valueOf(key)?.let { key.key to it } }
            .filterNot { onlySet && it.second.origin == DEFAULT_ORIGIN }
        echo()
        echoRows(rows)
        val nodeProperties = settings.nodePropertyValues().toList()
        if (nodeProperties.isNotEmpty()) {
            echo("\nPassed to the nodes as system properties:")
            echoRows(nodeProperties)
        }
        val ignored = cliSettings().ignoredConfigKeys()
        if (ignored.isNotEmpty()) echo("\nIgnored keys of the config file: ${ignored.joinToString()}")
    }

    private fun echoRows(rows: List<Pair<String, SettingValue>>) {
        if (rows.isEmpty()) {
            echo("No settings.")
            return
        }
        val shown = rows.map { (key, value) -> Triple(key, displayValue(key, value.raw), value.origin) }
        val keyWidth = shown.maxOf { it.first.length }
        val valueWidth = shown.maxOf { it.second.length }.coerceAtMost(MAX_VALUE_WIDTH)
        shown.forEach { (key, value, origin) ->
            echo("${key.padEnd(keyWidth)}  ${value.padEnd(valueWidth)}  ($origin)")
        }
    }

    private companion object {
        const val MAX_VALUE_WIDTH = 40
    }
}

/** Checks the settings and exits with 1 if any is unusable. */
internal class CheckCommand : SuspendingCliktCommand(name = "check") {

    override fun help(context: Context) =
        "Check the settings: values of the wrong type, ports out of range, files that do not exist, HTTPS without a key store, " +
            "config file keys nothing reads, and keys or environment variables spelled almost like a setting. Exits with 1 on errors."

    override suspend fun run() {
        val cli = cliSettings()
        val findings = checkSettings(cli.settings, cli.env, cli.ignoredConfigKeys()) { SystemFileSystem.exists(Path(it)) }
        findings.forEach { echo((if (it.error) "Error: " else "Warning: ") + it.message, err = it.error) }
        val errors = findings.count { it.error }
        val warnings = findings.size - errors
        if (errors > 0) {
            echo("$errors ${plural(errors, "error")}, $warnings ${plural(warnings, "warning")}.", err = true)
            throw ProgramResult(1)
        }
        echo(if (warnings == 0) "The settings are valid." else "The settings are valid, with $warnings ${plural(warnings, "warning")}.")
    }

    private fun plural(count: Int, word: String) = if (count == 1) word else "${word}s"
}

/** Turns a `solr.in.sh` or `solr.in.cmd` of earlier versions into a config file. */
internal class MigrateCommand : SuspendingCliktCommand(name = "migrate") {

    override fun help(context: Context) =
        "Turn the solr.in.sh or solr.in.cmd of an earlier Solr into a YAML config file, with renamed variables under their new keys. " +
            "What has no setting is listed, also as comments in the file."

    private val includeFile by argument("include-file").help("The solr.in.sh or solr.in.cmd to migrate.")

    private val output by option("-o", "--output", metavar = "file").help("Write the config file here instead of printing it; an existing file is not replaced.")

    override suspend fun run() {
        val path = Path(includeFile)
        if (!SystemFileSystem.exists(path)) throw CliktError("$includeFile does not exist.")
        val migration = migrateIncludeFile(readTextFile(includeFile), path.name)
        val target = output
        if (target == null) {
            echo(migration.yaml, trailingNewline = false)
        } else {
            if (SystemFileSystem.exists(Path(target))) throw CliktError("$target exists; choose another --output or remove it.")
            SystemFileSystem.sink(Path(target)).buffered().use { it.writeString(migration.yaml) }
            echo("Wrote $target. Point bin/solr at it with --config $target or SOLR_CONFIG=$target, and check it with 'bin/solr config check'.")
        }
        migration.notes.forEach { echo("Note: $it", err = true) }
    }
}

/** Prints the JSON Schema of the config file. */
internal class SchemaCommand : SuspendingCliktCommand(name = "schema") {

    override fun help(context: Context) =
        "Print a JSON Schema of the config file, for editors that complete and check YAML, such as with the comment " +
            "# yaml-language-server: \$schema=solr-config.schema.json"

    override suspend fun run() {
        echo(prettyJson.encodeToString(JsonObject.serializer(), configFileSchema()))
    }

    private companion object {
        val prettyJson = Json { prettyPrint = true }
    }
}
