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

package org.apache.solr.cli.commands

import com.github.ajalt.clikt.command.SuspendingCliktCommand
import com.github.ajalt.clikt.core.CliktError
import com.github.ajalt.clikt.core.Context
import com.github.ajalt.clikt.core.ProgramResult
import com.github.ajalt.clikt.parameters.options.default
import com.github.ajalt.clikt.parameters.options.flag
import com.github.ajalt.clikt.parameters.options.help
import com.github.ajalt.clikt.parameters.options.option
import com.github.ajalt.clikt.parameters.options.switch
import com.github.ajalt.clikt.parameters.types.long
import kotlin.time.Duration.Companion.milliseconds
import kotlinx.io.files.Path
import kotlinx.io.files.SystemFileSystem
import org.apache.solr.cli.domain.SolrState
import org.apache.solr.cli.http.SolrHttpClient
import org.apache.solr.cli.http.normalizeSolrUrl
import org.apache.solr.cli.platform.platform
import org.apache.solr.cli.services.SolrProbe
import org.apache.solr.cli.settings.SettingKeys
import org.apache.solr.cli.settings.settingOption
import org.apache.solr.cli.settings.settings

/**
 * Checks conditions that scripts rely on: who runs the CLI, which directories exist, and whether
 * and how Solr runs at a URL. The first failed assertion ends the command with its message,
 * unless `--exit-code` asks for the number of failed assertions as the exit code instead.
 */
internal class AssertCommand : SuspendingCliktCommand(name = "assert") {

    override fun help(context: Context) = "Assert conditions about the user, directories and running Solr nodes."

    private val root by option()
        .help("Assert that the CLI does (--root) or does not (--not-root) run as root.")
        .switch("--root" to true, "--not-root" to false)

    private val started by option("--started", metavar = "url")
        .help("Assert that Solr runs at the URL, waiting up to --timeout.")

    private val notStarted by option("--not-started", metavar = "url")
        .help("Assert that Solr does not run at the URL, waiting up to --timeout for it to stop.")

    private val cloud by option("--cloud", metavar = "url")
        .help("Assert that Solr runs in SolrCloud mode at the URL.")

    private val notCloud by option("--not-cloud", metavar = "url")
        .help("Assert that Solr runs in user-managed mode at the URL.")

    private val exists by option("--exists", metavar = "dir").help("Assert that the directory exists.")

    private val notExists by option("--not-exists", metavar = "dir").help("Assert that the directory does not exist.")

    private val sameUser by option("--same-user", metavar = "dir")
        .help("Assert that the CLI runs as the user who owns the directory.")

    private val message by option("--message").help("Message to fail with instead of the assertion's own.")

    private val timeoutMs by option("--timeout", metavar = "ms")
        .help("How long to wait for --started and --not-started.")
        .long()
        .default(1000)

    private val exitCode by option("--exit-code")
        .help("Exit with the number of failed assertions instead of a message.")
        .flag()

    private val credentials by settingOption("-u", "--credentials", key = SettingKeys.CREDENTIALS, metavar = "user[:password]")
        .help("Credentials as username:password; at a terminal, a username alone asks for the password.")

    private var failures = 0

    override suspend fun run() {
        root?.let { checkRoot(it) }
        exists?.let { if (!SystemFileSystem.exists(Path(it))) fail("Directory $it does not exist.") }
        notExists?.let { if (SystemFileSystem.exists(Path(it))) fail("Directory $it should not exist.") }
        sameUser?.let { checkSameUser(it) }
        if (listOfNotNull(started, notStarted, cloud, notCloud).isNotEmpty()) {
            val settings = settings().withOverrides(listOfNotNull(credentials?.let { SettingKeys.CREDENTIALS.key to it }).toMap())
            SolrHttpClient(platform().httpEngine(settings), settings).use { client ->
                val probe = SolrProbe(client)
                started?.let { assertStarted(probe, normalizeSolrUrl(it)) }
                notStarted?.let { assertNotStarted(probe, normalizeSolrUrl(it)) }
                cloud?.let { assertMode(probe, normalizeSolrUrl(it), cloud = true) }
                notCloud?.let { assertMode(probe, normalizeSolrUrl(it), cloud = false) }
            }
        }
        if (failures > 0) throw ProgramResult(failures)
    }

    private fun checkRoot(mustBeRoot: Boolean) {
        val elevated = platform().privileges.isElevated()
        if (mustBeRoot && !elevated) fail("Must run as root user")
        if (!mustBeRoot && elevated) fail("Not allowed to run as root user")
    }

    private fun checkSameUser(dir: String) {
        if (!SystemFileSystem.exists(Path(dir))) return fail("Directory $dir does not exist.")
        val privileges = platform().privileges
        val owner = privileges.ownerOf(dir)
        val user = privileges.currentUser()
        if (owner != user) fail("Must run as user $owner. We are $user")
    }

    private val timeout get() = timeoutMs.milliseconds

    private val seconds get() = timeoutMs / 1000

    private suspend fun assertStarted(probe: SolrProbe, url: String) {
        val state = probe.awaitState(url, timeout) { it.isOnline }
        if (!state.isOnline) fail("Solr is not running on url $url after $seconds seconds")
    }

    private suspend fun assertNotStarted(probe: SolrProbe, url: String) {
        val state = probe.awaitState(url, timeout) { !it.isOnline }
        if (state.isOnline) fail("Solr is still running at $url after $seconds seconds")
    }

    private suspend fun assertMode(probe: SolrProbe, url: String, cloud: Boolean) {
        when (val state = probe.awaitState(url, timeout) { it.isOnline }) {
            is SolrState.Online -> when {
                cloud && !state.mode.isCloud -> fail("Solr is not running in cloud mode on $url")
                !cloud && state.mode.isCloud -> fail("Solr is not running in standalone mode on $url")
            }
            SolrState.AuthRequired -> throw CliktError("Solr at $url requires authentication. Pass --credentials.")
            else -> fail("Solr is not running on url $url after $seconds seconds")
        }
    }

    /** Counts the failure for `--exit-code`, otherwise ends the command with the message. */
    private fun fail(text: String) {
        if (!exitCode) throw CliktError(message ?: text)
        failures++
    }
}
