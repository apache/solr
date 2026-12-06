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

import com.github.ajalt.clikt.command.SuspendingCliktCommand
import com.github.ajalt.clikt.core.subcommands
import com.github.ajalt.clikt.parameters.types.int
import java.io.File
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertNotEquals
import kotlinx.coroutines.test.runTest
import org.apache.solr.cli.commands.SolrCommand
import org.apache.solr.cli.settings.SettingKeys
import org.apache.solr.cli.settings.settingOption
import org.apache.solr.cli.settings.settings

class SettingsIntegrationTest {

    /** Reads the port through an option and through the injected settings. */
    private class ProbeCommand : SuspendingCliktCommand(name = "probe") {
        val port by settingOption("-p", "--port", key = SettingKeys.PORT).int()
        var optionPort: Int? = null
        var settingsPort: Int? = null

        override suspend fun run() {
            optionPort = port
            settingsPort = settings()[SettingKeys.PORT]
        }
    }

    private class Result(val exitCode: Int, val out: String, val err: String, val probe: ProbeCommand)

    private suspend fun run(args: List<String>, env: Map<String, String> = emptyMap()): Result {
        val out = StringBuilder()
        val err = StringBuilder()
        val probe = ProbeCommand()
        val exitCode = runCli(
            args = args,
            env = env,
            out = { out.append(it) },
            err = { err.append(it) },
            root = SolrCommand().subcommands(probe),
        )
        return Result(exitCode, out.toString(), err.toString(), probe)
    }

    @Test
    fun helpIsPrintedToOutAndExitsWithZero() = runTest {
        val result = run(listOf("probe", "--help"))
        assertEquals(0, result.exitCode)
        assertContains(result.out, "Usage")
    }

    @Test
    fun unknownOptionIsReportedToErrWithNonZeroExit() = runTest {
        val result = run(listOf("probe", "--no-such-option"))
        assertNotEquals(0, result.exitCode)
        assertContains(result.err, "no-such-option")
    }

    @Test
    fun environmentVariableIsUsedWhenNoFlagIsGiven() = runTest {
        val result = run(listOf("probe"), env = mapOf("SOLR_PORT" to "9000"))
        assertEquals(0, result.exitCode)
        assertEquals(9000, result.probe.optionPort)
        assertEquals(9000, result.probe.settingsPort)
    }

    @Test
    fun flagBeatsEnvironmentVariable() = runTest {
        val result = run(listOf("probe", "--port", "9100"), env = mapOf("SOLR_PORT" to "9000"))
        assertEquals(9100, result.probe.optionPort)
    }

    @Test
    fun configFileSuppliesValueWhenNeitherFlagNorEnvironmentIsSet() = runTest {
        val config = File.createTempFile("solr", ".yaml").apply {
            deleteOnExit()
            writeText("solr:\n  port: 9200\n")
        }
        val result = run(listOf("--config", config.absolutePath, "probe"))
        assertEquals(0, result.exitCode)
        assertEquals(9200, result.probe.optionPort)
        assertEquals(9200, result.probe.settingsPort)
    }

    @Test
    fun configFileLocationCanComeFromTheEnvironment() = runTest {
        val config = File.createTempFile("solr", ".yaml").apply {
            deleteOnExit()
            writeText("solr:\n  port: 9300\n")
        }
        val result = run(listOf("probe"), env = mapOf("SOLR_CONFIG" to config.absolutePath))
        assertEquals(9300, result.probe.optionPort)
    }

    @Test
    fun missingConfigFileIsAUsageErrorNotAStackTrace() = runTest {
        val result = run(listOf("--config", "does-not-exist.yaml", "probe"))
        assertNotEquals(0, result.exitCode)
        assertContains(result.err, "does-not-exist.yaml")
    }
}
