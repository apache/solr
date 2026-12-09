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

package org.apache.solr.cli.refguide

import com.github.ajalt.clikt.core.BaseCliktCommand
import com.github.ajalt.clikt.core.Context
import com.github.ajalt.clikt.output.HelpFormatter.ParameterHelp
import com.github.ajalt.clikt.output.HelpFormatter.Tags
import java.io.File
import kotlin.system.exitProcess
import org.apache.solr.cli.platform.PlatformServices
import org.apache.solr.cli.settings.CliSettings
import org.apache.solr.cli.settings.SettingKey
import org.apache.solr.cli.settings.SettingKeys
import org.apache.solr.cli.solrCommand

/** One command's reference page: its file name in `pages/cli/`, its command path and its AsciiDoc. */
data class RefGuidePage(val fileName: String, val path: List<String>, val content: String) {
    val title: String get() = (listOf("bin/solr") + path).joinToString(" ")
}

/**
 * Renders the ref guide's command reference pages from the help of a Clikt command tree, the
 * same help that `--help` prints. Every command below [root] gets a page; [root] itself has none.
 */
fun refGuidePages(root: BaseCliktCommand<*>, rootContext: Context = root.resetContext()): List<RefGuidePage> {
    val pages = mutableListOf<RefGuidePage>()
    fun visit(command: BaseCliktCommand<*>, parent: Context, path: List<String>) {
        if (command.hiddenFromHelp) return
        val context = command.resetContext(parent)
        val commandPath = path + command.commandName
        pages += RefGuidePage(pageFileName(commandPath), commandPath, renderPage(command, context, commandPath))
        command.registeredSubcommands().forEach { visit(it, context, commandPath) }
    }
    root.registeredSubcommands().forEach { visit(it, rootContext, emptyList()) }
    return pages.sortedWith(byPath)
}

/** Parents before their children, siblings by name. */
private val byPath = compareBy<RefGuidePage> { it.path.joinToString("\u0000") }

internal fun pageFileName(path: List<String>) = (listOf("solr") + path).joinToString("-") + ".adoc"

private fun renderPage(command: BaseCliktCommand<*>, context: Context, path: List<String>): String {
    val params = command.allHelpParams()
    val options = params.filterIsInstance<ParameterHelp.Option>()
    val arguments = params.filterIsInstance<ParameterHelp.Argument>()
    val subcommands = params.filterIsInstance<ParameterHelp.Subcommand>()
    val title = (listOf("bin/solr") + path).joinToString(" ")
    return buildString {
        append(LICENSE_HEADER)
        append(DO_NOT_EDIT)
        append("\n= ").append(title).append("\n:page-toclevels: 2\n")

        append("\n== Synopsis\n\n....\n").append(synopsis(title, options, arguments, subcommands)).append("\n....\n")

        command.commandHelp(context).trim().takeIf { it.isNotEmpty() }?.let {
            append("\n== Description\n\n").append(escape(it)).append('\n')
        }
        if (options.isNotEmpty()) {
            append("\n== Options\n")
            options.forEach { append('\n').append(optionEntry(it)) }
        }
        if (arguments.isNotEmpty()) {
            append("\n== Arguments\n")
            arguments.forEach { append('\n').append(argumentEntry(it)) }
        }
        if (subcommands.isNotEmpty()) {
            append("\n== Commands\n")
            subcommands.forEach { sub ->
                append("\nxref:cli/").append(pageFileName(path + sub.name)).append('[').append(sub.name).append("]::\n")
                append("  ").append(escape(sub.help.trim())).append('\n')
            }
        }
        command.commandHelpEpilog(context).trimIndent().trim().takeIf { it.isNotEmpty() }?.let {
            append("\n== Notes\n\n....\n").append(it).append("\n....\n")
        }
    }
}

private fun synopsis(
    title: String,
    options: List<ParameterHelp.Option>,
    arguments: List<ParameterHelp.Argument>,
    subcommands: List<ParameterHelp.Subcommand>,
): String = buildList {
    add(title)
    if (options.isNotEmpty()) add("[<options>]")
    arguments.forEach { add(argumentUsage(it)) }
    if (subcommands.isNotEmpty()) add("<command> [<args>]...")
}.joinToString(" ")

private fun argumentUsage(argument: ParameterHelp.Argument): String {
    val name = argument.name.let { if (it.startsWith('<')) it else "<${it.lowercase()}>" }
    val repeated = if (argument.repeatable) "$name..." else name
    return if (argument.required) repeated else "[$repeated]"
}

private fun optionEntry(option: ParameterHelp.Option): String {
    val names = (option.names.sortedBy { it.length } + option.secondaryNames.sortedBy { it.length })
        .joinToString(", ") { "*${escape(it)}*" }
    val metavar = option.metavar?.takeIf { option.nvalues.last > 0 }?.let { "=_${escape(it)}_" }.orEmpty()
    return "$names$metavar::\n  ${describe(option.help, option.tags)}\n"
}

private fun argumentEntry(argument: ParameterHelp.Argument): String {
    val tags = if (argument.required) argument.tags + (Tags.REQUIRED to "") else argument.tags
    return "_${escape(argumentUsage(argument).removeSurrounding("[", "]"))}_::\n  ${describe(argument.help, tags)}\n"
}

/** The help text of a parameter, with its required marker, and its default value unless the help names one. */
private fun describe(help: String, tags: Map<String, String>): String = buildList {
    if (Tags.REQUIRED in tags) add("*(required)*")
    help.trim().takeIf { it.isNotEmpty() }?.let { add(escape(it)) }
    tags[Tags.DEFAULT]?.takeIf { it.isNotEmpty() && !help.contains("default", ignoreCase = true) }
        ?.let { add("Default: `${it.replace("`", "\\`")}`.") }
}.joinToString(" ").ifEmpty { "{empty}" }

/** Keeps help text literal: no attribute references, and line breaks of the help stay one paragraph. */
private fun escape(text: String): String = text
    .replace("{", "\\{")
    .replace(Regex("\\s*\\n\\s*"), " ")

/** The `xref` table of every page, kept in `pages/cli/index.adoc` between marker comments. */
fun commandTable(pages: List<RefGuidePage>): String = buildString {
    append("[cols=\"1,2\",options=\"header\"]\n|===\n|Command |Description\n\n")
    pages.forEach { append("|xref:cli/").append(it.fileName).append('[').append(it.title).append("] |").append(it.summary).append('\n') }
    append("|===")
}

/** The navigation entries of every page, parents before their children, under `pages/cli/index.adoc`. */
fun navEntries(pages: List<RefGuidePage>): String = pages
    .sortedWith(byPath)
    // the generated pages hang off cli/index.adoc, which sits under the control script page
    .joinToString("\n") { "*".repeat(it.path.size + 2) + " xref:cli/${it.fileName}[${it.path.last()}]" }

private val RefGuidePage.summary: String
    get() = Regex("(?s)== Description\n\n(.*?)\n").find(content)?.groupValues?.get(1)?.substringBefore(". ")?.removeSuffix(".")
        ?.let { "$it." }.orEmpty()

/** The table of every setting: its key, its environment variable and its default. */
fun settingsTable(keys: List<SettingKey<*>> = SettingKeys.all): String = buildString {
    append("[cols=\"3,3,2\",options=\"header\"]\n|===\n|Key |Environment variable |Default\n\n")
    keys.sortedBy { it.key }.forEach { key ->
        append("|`").append(key.key).append("` |`").append(key.envName).append("` |")
        key.default?.let { append('`').append(it).append('`') }
        append('\n')
    }
    append("|===")
}

/** Replaces the lines between `// <marker>-START` and `// <marker>-END` in [text] with [replacement]. */
fun replaceBetweenMarkers(text: String, marker: String, replacement: String): String {
    val pattern = Regex("(?s)(// $marker-START\\n).*?(// $marker-END)")
    require(pattern.containsMatchIn(text)) { "No // $marker-START and // $marker-END markers" }
    return pattern.replace(text) { it.groupValues[1] + replacement + "\n" + it.groupValues[2] }
}

/** Ignores what does not show on a rendered page: line endings and trailing whitespace. */
internal fun normalized(text: String) = text.replace("\r\n", "\n").replace(Regex("(?m)[ \\t]+$"), "").trim()

/** The files of the command reference in a deployment guide directory, as the CLI's help has them. */
private class RefGuide(guide: File) {
    val cliDir = File(guide, "pages/cli")
    private val index = File(cliDir, "index.adoc")
    val nav = File(guide, "deployment-nav.adoc")
    private val controlScript = File(guide, "pages/solr-control-script-reference.adoc")
    val pages = refGuidePages(documentedTree())
    val expected = pages.associate { it.fileName to it.content } +
        (index.name to replaceBetweenMarkers(index.readText(), "CLI-DOCS-TABLE", commandTable(pages))) +
        ("../${controlScript.name}" to replaceBetweenMarkers(controlScript.readText(), "CLI-SETTINGS", settingsTable()))
    val expectedNav = replaceBetweenMarkers(nav.readText(), "CLI-DOCS", navEntries(pages))
    val stale = cliDir.listFiles { file -> file.name.startsWith("solr-") && file.name.endsWith(".adoc") }
        .orEmpty().map { it.name }.filter { it !in expected }.sorted()
}

/** The command tree the reference documents: `service` included, which exists only where systemd does. */
private fun documentedTree() = solrCommand(withService = true, launchd = false).apply {
    val settings = CliSettings(emptyMap())
    configureContext {
        readEnvvar = { null }
        valueSource = settings
        data[CliSettings.CONTEXT_KEY] = settings
    }
}

/** Rewrites the pages, the command table and the navigation of [guide]; deletes pages of commands that are gone. */
fun writeRefGuide(guide: File): Int {
    val refGuide = RefGuide(guide)
    refGuide.expected.forEach { (name, content) -> File(refGuide.cliDir, name).writeText(content) }
    refGuide.nav.writeText(refGuide.expectedNav)
    refGuide.stale.forEach { File(refGuide.cliDir, it).delete() }
    return refGuide.pages.size
}

/** What differs between the command reference in [guide] and what [writeRefGuide] would write. */
fun refGuideIssues(guide: File): List<String> {
    val refGuide = RefGuide(guide)
    val pages = refGuide.expected.mapNotNull { (name, content) ->
        val file = File(refGuide.cliDir, name)
        when {
            !file.exists() -> "missing: $name"
            normalized(file.readText()) != normalized(content) -> "out of date: $name"
            else -> null
        }
    }
    val nav = refGuide.nav.takeIf { normalized(it.readText()) != normalized(refGuide.expectedNav) }?.let { "out of date: ${it.name}" }
    return pages + listOfNotNull(nav) + refGuide.stale.map { "no such command: $it" }
}

/**
 * `generate <deployment-guide dir>` writes the command reference of the ref guide; `check
 * <deployment-guide dir>` fails when it differs from what the CLI's help would generate.
 */
fun main(args: Array<String>) {
    require(args.size == 2 && args[0] in setOf("generate", "check")) { "Usage: (generate|check) <deployment-guide directory>" }
    val guide = File(args[1])
    if (args[0] == "generate") {
        println("Wrote ${writeRefGuide(guide)} command pages to ${File(guide, "pages/cli")}")
        return
    }
    val issues = refGuideIssues(guide)
    if (issues.isNotEmpty()) {
        System.err.println(
            "The ref guide's command pages differ from the CLI's help. Run `./gradlew -p cli generateRefGuidePages`.\n" +
                issues.joinToString("\n") { "  - $it" },
        )
        exitProcess(1)
    }
}

private val LICENSE_HEADER = """
    // Licensed to the Apache Software Foundation (ASF) under one
    // or more contributor license agreements.  See the NOTICE file
    // distributed with this work for additional information
    // regarding copyright ownership.  The ASF licenses this file
    // to you under the Apache License, Version 2.0 (the
    // "License"); you may not use this file except in compliance
    // with the License.  You may obtain a copy of the License at
    //
    //   http://www.apache.org/licenses/LICENSE-2.0
    //
    // Unless required by applicable law or agreed to in writing,
    // software distributed under the License is distributed on an
    // "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
    // KIND, either express or implied.  See the License for the
    // specific language governing permissions and limitations
    // under the License.

""".trimIndent()

private val DO_NOT_EDIT = """
    //
    // DO NOT EDIT -- this page is generated from the help of the CLI in cli/.
    // To update it, change the help there and run:
    //   ./gradlew -p cli generateRefGuidePages

""".trimIndent()
