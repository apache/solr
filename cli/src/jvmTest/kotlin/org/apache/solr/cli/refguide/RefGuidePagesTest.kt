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

import com.github.ajalt.clikt.core.CliktCommand
import com.github.ajalt.clikt.core.Context
import com.github.ajalt.clikt.core.subcommands
import com.github.ajalt.clikt.parameters.arguments.argument
import com.github.ajalt.clikt.parameters.arguments.optional
import com.github.ajalt.clikt.parameters.options.default
import com.github.ajalt.clikt.parameters.options.flag
import com.github.ajalt.clikt.parameters.options.option
import com.github.ajalt.clikt.parameters.options.required
import java.io.File
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import org.apache.solr.cli.settings.SettingKey
import org.junit.jupiter.api.io.TempDir

class RefGuidePagesTest {

    private class Root : CliktCommand(name = "solr") {
        override fun run() = Unit
    }

    private class Zk : CliktCommand(name = "zk") {
        override fun help(context: Context) = "Manage ZooKeeper."
        override fun run() = Unit
    }

    private class Copy : CliktCommand(name = "cp") {
        override fun help(context: Context) = "Copy files.\nAlso {directories}."
        override fun helpEpilog(context: Context) = "Copy all:  solr zk cp -r zk:/ /dir"
        val host by option("-z", "--zk-host", metavar = "host:port", help = "ZooKeeper to use.").required()
        val timeout by option("--timeout", metavar = "ms", help = "Timeout.").default("30000")
        val recursive by option("-r", "--recursive", help = "Recurse.").flag()
        val user by option("--user", metavar = "name", help = "User; solr by default.").default("solr")
        val source by argument(help = "What to copy.")
        val target by argument(help = "Where to.").optional()
        override fun run() = Unit
    }

    private class Hidden : CliktCommand(name = "secret") {
        override val hiddenFromHelp = true
        override fun run() = Unit
    }

    private fun pages() = refGuidePages(Root().subcommands(Zk().subcommands(Copy()), Hidden()))

    @Test
    fun everyVisibleCommandHasAPageParentsFirst() {
        val pages = pages()
        assertEquals(listOf("solr-zk.adoc", "solr-zk-cp.adoc"), pages.map { it.fileName })
        assertEquals(listOf("bin/solr zk", "bin/solr zk cp"), pages.map { it.title })
    }

    @Test
    fun pageShowsSynopsisOptionsArgumentsAndNotes() {
        val page = pages().single { it.fileName == "solr-zk-cp.adoc" }.content
        assertContains(page, "// DO NOT EDIT")
        assertContains(page, "= bin/solr zk cp\n:page-toclevels: 2\n")
        assertContains(page, "....\nbin/solr zk cp [<options>] <source> [<target>]\n....")
        assertContains(page, "== Description\n\nCopy files. Also \\{directories}.\n")
        assertContains(page, "*-z*, *--zk-host*=_host:port_::\n  *(required)* ZooKeeper to use.\n")
        assertContains(page, "*--timeout*=_ms_::\n  Timeout. Default: `30000`.\n")
        assertContains(page, "*-r*, *--recursive*::\n  Recurse.\n")
        assertContains(page, "*--user*=_name_::\n  User; solr by default.\n")
        assertContains(page, "_<source>_::\n  *(required)* What to copy.\n")
        assertContains(page, "_<target>_::\n  Where to.\n")
        assertContains(page, "== Notes\n\n....\nCopy all:  solr zk cp -r zk:/ /dir\n....\n")
    }

    @Test
    fun groupPageLinksItsCommands() {
        val page = pages().single { it.fileName == "solr-zk.adoc" }.content
        assertContains(page, "bin/solr zk [<options>] <command> [<args>]...")
        assertContains(page, "== Commands\n\nxref:cli/solr-zk-cp.adoc[cp]::\n  Copy files.\n")
        assertFalse("== Arguments" in page)
    }

    @Test
    fun tableAndNavListEveryPage() {
        val pages = pages()
        assertEquals(
            "[cols=\"1,2\",options=\"header\"]\n|===\n|Command |Description\n\n" +
                "|xref:cli/solr-zk.adoc[bin/solr zk] |Manage ZooKeeper.\n" +
                "|xref:cli/solr-zk-cp.adoc[bin/solr zk cp] |Copy files.\n|===",
            commandTable(pages),
        )
        assertEquals("*** xref:cli/solr-zk.adoc[zk]\n**** xref:cli/solr-zk-cp.adoc[cp]", navEntries(pages))
    }

    @Test
    fun settingsTableListsKeysWithTheirVariablesAndDefaults() {
        val table = settingsTable(listOf(SettingKey.int("solr.port", 8983), SettingKey.string("solr.home")))
        assertEquals(
            "[cols=\"3,3,2\",options=\"header\"]\n|===\n|Key |Environment variable |Default\n\n" +
                "|`solr.home` |`SOLR_HOME` |\n" +
                "|`solr.port` |`SOLR_PORT` |`8983`\n|===",
            table,
        )
    }

    @Test
    fun markersAreReplacedAndRequired() {
        val text = "a\n// X-START\nold\n// X-END\nb\n"
        assertEquals("a\n// X-START\nnew \$1\n// X-END\nb\n", replaceBetweenMarkers(text, "X", "new \$1"))
        assertFailsWith<IllegalArgumentException> { replaceBetweenMarkers("a\n", "X", "new") }
    }

    @Test
    fun checkFindsNoIssueInGeneratedPagesAndReportsStaleOnes(@TempDir dir: File) {
        val guide = File(dir, "deployment-guide").apply { File(this, "pages/cli").mkdirs() }
        File(guide, "pages/cli/index.adoc").writeText("// CLI-DOCS-TABLE-START\n// CLI-DOCS-TABLE-END\n")
        File(guide, "deployment-nav.adoc").writeText("// CLI-DOCS-START\n// CLI-DOCS-END\n")
        File(guide, "pages/solr-control-script-reference.adoc").writeText("// CLI-SETTINGS-START\n// CLI-SETTINGS-END\n")
        writeRefGuide(guide)
        assertEquals(emptyList(), refGuideIssues(guide))

        File(guide, "pages/cli/solr-gone.adoc").writeText("stale")
        File(guide, "pages/cli/solr-zk-cp.adoc").appendText("edited by hand\n")
        File(guide, "pages/cli/solr-zk.adoc").delete()
        assertEquals(
            listOf("missing: solr-zk.adoc", "out of date: solr-zk-cp.adoc", "no such command: solr-gone.adoc"),
            refGuideIssues(guide),
        )
        writeRefGuide(guide)
        assertFalse(File(guide, "pages/cli/solr-gone.adoc").exists())
        assertEquals(emptyList(), refGuideIssues(guide))
    }
}
