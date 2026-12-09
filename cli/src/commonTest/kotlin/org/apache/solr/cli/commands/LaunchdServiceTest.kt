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

import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue
import kotlinx.coroutines.runBlocking
import org.apache.solr.cli.runCli
import org.apache.solr.cli.service.LaunchdHost
import org.apache.solr.cli.service.isSafeAgentPath
import org.apache.solr.cli.service.launchAgentInstallDir
import org.apache.solr.cli.testing.FakePlatformServices

class LaunchdServiceTest {

    private class FakeLaunchdHost : LaunchdHost {
        override val homeDir = "/Users/me"
        override val uid = 501L
        val files = mutableMapOf<String, String>()
        val dirs = mutableSetOf<String>()
        val launchctl = mutableListOf<List<String>>()
        var launchctlSucceeds = true

        override fun exists(path: String) = path in files || path in dirs
        override fun createDirectories(path: String) {
            dirs += path
        }
        override fun write(path: String, text: String) {
            files[path] = text
        }
        override fun read(path: String) = files.getValue(path)
        override fun copy(from: String, to: String) {
            files[to] = files[from] ?: "copy of $from"
        }
        override fun delete(path: String) {
            files.remove(path)
        }
        override fun launchctl(vararg args: String): Pair<Boolean, String> {
            launchctl += args.toList()
            return launchctlSucceeds to (if (launchctlSucceeds) "" else "Bootstrap failed: 5: Input/output error")
        }
    }

    private val host = FakeLaunchdHost().apply {
        files["/opt/solr-10.0.0/bin/solr"] = ""
        files["/opt/solr-10.0.0/server/start.jar"] = ""
    }
    private val platform = FakePlatformServices().apply { launchdHost = host }
    private val plist = "/Users/me/Library/LaunchAgents/org.apache.solr.solr.plist"

    private fun service(vararg args: String): Pair<Int, String> = runBlocking {
        val out = StringBuilder()
        val code = runCli(listOf("service") + args, env = mapOf("JAVA_HOME" to "/jdk"), out = { out.append(it) }, err = { out.append(it) }, platform = platform)
        code to out.toString()
    }

    @Test
    fun installWritesTheAgentAndTheConfigAndStartsIt() {
        val (code, out) = service("install", "--install-dir", "/opt/solr-10.0.0", "-p", "8984")
        assertEquals(0, code, out)

        val agent = host.files.getValue(plist)
        assertContains(agent, "<key>Label</key>\n  <string>org.apache.solr.solr</string>")
        assertContains(agent, "<string>/opt/solr-10.0.0/bin/solr</string>\n    <string>start</string>\n    <string>--foreground</string>")
        assertContains(agent, "<key>SOLR_CONFIG</key><string>/Users/me/Library/Solr/solr/solr.yaml</string>")
        assertContains(agent, "<key>JAVA_HOME</key><string>/jdk</string>")
        assertContains(agent, "<key>KeepAlive</key>\n  <dict><key>SuccessfulExit</key><false/></dict>")
        assertEquals("/opt/solr-10.0.0", launchAgentInstallDir(agent))

        val config = host.files.getValue("/Users/me/Library/Solr/solr/solr.yaml")
        assertContains(config, "solr.port: 8984")
        assertContains(config, "solr.home: \"/Users/me/Library/Solr/solr/data\"")
        assertTrue("/Users/me/Library/Solr/solr/logs" in host.dirs)
        assertTrue("/Users/me/Library/Solr/solr/data/solr.xml" in host.files)
        assertEquals(listOf(listOf("bootstrap", "gui/501", plist)), host.launchctl)
        assertContains(out, "Service solr installed")
    }

    @Test
    fun aSecondInstallNeedsUpgradeWhichReplacesTheAgent() {
        service("install", "--install-dir", "/opt/solr-10.0.0")
        val (code, out) = service("install", "--install-dir", "/opt/solr-10.0.0")
        assertEquals(1, code, out)
        assertContains(out, "already exists. To run another installation with it, use --upgrade.")

        host.files["/opt/solr-10.1.0/bin/solr"] = ""
        host.files["/opt/solr-10.1.0/server/start.jar"] = ""
        host.launchctl.clear()
        val (upgraded, upgradeOut) = service("install", "--install-dir", "/opt/solr-10.1.0", "--upgrade")
        assertEquals(0, upgraded, upgradeOut)
        assertEquals(listOf("bootout", "gui/501/org.apache.solr.solr"), host.launchctl.first())
        assertEquals("/opt/solr-10.1.0", launchAgentInstallDir(host.files.getValue(plist)))
        assertContains(upgradeOut, "solr.yaml already exists, keeping it.")
    }

    @Test
    fun installRefusesRootAndPathsWithSpaces() {
        platform.elevated = true
        assertContains(service("install", "--install-dir", "/opt/solr-10.0.0").second, "not as root")
        platform.elevated = false
        assertContains(service("install", "--install-dir", "/opt/solr-10.0.0", "--var-dir", "/Users/me/my solr").second, "without spaces")
        assertFalse(isSafeAgentPath("relative/dir"))
        assertContains(service("install", "--install-dir", "/opt/nothing").second, "is not an unpacked Solr installation")
    }

    @Test
    fun aFailedStartIsReported() {
        host.launchctlSucceeds = false
        val (code, out) = service("install", "--install-dir", "/opt/solr-10.0.0")
        assertEquals(1, code, out)
        assertContains(out, "launchctl could not start org.apache.solr.solr: Bootstrap failed")
    }

    @Test
    fun noStartLeavesTheAgentForTheNextLogin() {
        val (code, out) = service("install", "--install-dir", "/opt/solr-10.0.0", "--no-start")
        assertEquals(0, code, out)
        assertTrue(host.launchctl.isEmpty())
        assertContains(out, "launchctl bootstrap gui/501 $plist")
    }

    @Test
    fun uninstallRemovesTheAgentAndKeepsTheData() {
        service("install", "--install-dir", "/opt/solr-10.0.0")
        host.launchctl.clear()
        val (code, out) = service("uninstall")
        assertEquals(0, code, out)
        assertEquals(listOf(listOf("bootout", "gui/501/org.apache.solr.solr")), host.launchctl)
        assertFalse(plist in host.files)
        assertContains(out, "Kept the installation /opt/solr-10.0.0, /Users/me/Library/Solr/solr/solr.yaml and the data in /Users/me/Library/Solr/solr/data")
        assertContains(service("uninstall").second, "not found!")
    }
}
