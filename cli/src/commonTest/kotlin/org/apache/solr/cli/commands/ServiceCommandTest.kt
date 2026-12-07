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
import org.apache.solr.cli.service.SystemdUnit
import org.apache.solr.cli.testing.FakePlatformServices
import org.apache.solr.cli.testing.FakeServiceHost

class ServiceCommandTest {

    private val host = FakeServiceHost().apply { files["/tmp/solr-10.0.0.tgz"] = "archive" }
    private val platform = FakePlatformServices().apply {
        elevated = true
        serviceHost = host
    }

    private class Result(val code: Int, val out: String, val err: String) {
        val all get() = out + err
    }

    private fun service(vararg args: String): Result = runBlocking {
        val out = StringBuilder()
        val err = StringBuilder()
        val code = runCli(listOf("service") + args, env = emptyMap(), out = { out.append(it) }, err = { err.append(it) }, platform = platform)
        Result(code, out.toString(), err.toString())
    }

    private fun assertBefore(first: String, second: String) {
        val a = host.ops.indexOf(first)
        val b = host.ops.indexOf(second)
        assertTrue(a >= 0 && b >= 0 && a < b, "expected '$first' before '$second' in ${host.ops}")
    }

    @Test
    fun installSetsUpAndStartsTheService() {
        val result = service("install", "/tmp/solr-10.0.0.tgz")
        assertEquals(0, result.code, result.all)

        assertTrue("useradd solr /var/solr" in host.ops, host.ops.toString())
        assertTrue("extract /tmp/solr-10.0.0.tgz /opt" in host.ops)
        assertTrue("chown /opt/solr-10.0.0 root: -R" in host.ops)
        assertTrue("chmod /opt/solr-10.0.0 rwxr-xr-x rw-r--r--" in host.ops)
        assertTrue("chmod /opt/solr-10.0.0/bin rwxr-xr-x rwxr-xr-x" in host.ops)
        assertEquals("/opt/solr-10.0.0", host.links["/opt/solr"])

        val unit = "/etc/systemd/system/solr.service"
        assertEquals(SystemdUnit(user = "solr", installLink = "/opt/solr", configFile = "/etc/default/solr.yaml").render(), host.files[unit])
        assertTrue("chown $unit root:" in host.ops)
        assertTrue("chmod $unit rwxr-xr-x rw-r--r--" in host.ops)

        assertEquals(
            """
            # Settings of the Solr service solr, written by 'solr service install'
            solr.pid.dir: "/var/solr"
            solr.home: "/var/solr/data"
            solr.log4j.props: "/var/solr/log4j2.xml"
            solr.logs.dir: "/var/solr/logs"
            solr.port: 8983

            """.trimIndent(),
            host.files["/etc/default/solr.yaml"],
        )
        assertTrue("chown /etc/default/solr.yaml root:solr" in host.ops)
        assertTrue("chmod /etc/default/solr.yaml rwxr-x--- rw-r-----" in host.ops)

        assertTrue("/var/solr/data" in host.dirs && "/var/solr/logs" in host.dirs)
        assertEquals("<Configuration/>", host.files["/var/solr/log4j2.xml"])
        assertTrue("chown /var/solr solr: -R" in host.ops)
        assertTrue("chmod /var/solr rwxr-x--- rw-r-----" in host.ops)

        assertEquals(listOf("daemon-reload", "enable solr.service", "start solr.service"), host.systemctlCalls)
        assertBefore("write $unit", "systemctl daemon-reload")
        assertContains(result.out, "Service solr installed.")
        assertContains(result.out, "Customize Solr startup configuration in /etc/default/solr.yaml")
    }

    @Test
    fun optionsNameTheServiceDirectoriesPortAndUser() {
        host.dirs += "/usr/local"
        val result = service(
            "install", "/tmp/solr-10.0.0.tgz", "--service-name", "search", "--var-dir", "/srv/search",
            "--extract-dir", "/usr/local", "-p", "8984", "--user", "searcher", "--no-start",
        )
        assertEquals(0, result.code, result.all)
        assertEquals("/usr/local/solr-10.0.0", host.links["/usr/local/search"])
        assertEquals(
            SystemdUnit(user = "searcher", installLink = "/usr/local/search", configFile = "/etc/default/search.yaml").render(),
            host.files["/etc/systemd/system/search.service"],
        )
        val config = host.files["/etc/default/search.yaml"].orEmpty()
        assertContains(config, "solr.home: \"/srv/search/data\"")
        assertContains(config, "solr.port: 8984")
        assertTrue("useradd searcher /srv/search" in host.ops)
        assertEquals(listOf("daemon-reload", "enable search.service"), host.systemctlCalls)
        assertContains(result.out, "Not starting Solr service (option --no-start given). Start manually with 'systemctl start search'")
    }

    @Test
    fun theVarDirFollowsTheServiceName() {
        assertEquals(0, service("install", "/tmp/solr-10.0.0.tgz", "--service-name", "search", "--no-start").code)
        assertContains(host.files["/etc/default/search.yaml"].orEmpty(), "solr.home: \"/var/search/data\"")
    }

    @Test
    fun installNeedsRoot() {
        platform.elevated = false
        val result = service("install", "/tmp/solr-10.0.0.tgz")
        assertEquals(1, result.code)
        assertContains(result.err, "must be run as root")
        assertTrue(host.ops.isEmpty())
    }

    @Test
    fun theArchiveMustBeAnExistingTgzAndTheExtractDirMustExist() {
        assertContains(service("install", "/tmp/missing.tgz").err, "/tmp/missing.tgz not found")
        host.files["/tmp/solr.zip"] = "zip"
        assertContains(service("install", "/tmp/solr.zip").err, "expected a .tgz file")
        assertContains(service("install", "/tmp/solr-10.0.0.tgz", "--extract-dir", "/nowhere").err, "/nowhere not found")
        assertTrue(host.ops.isEmpty())
    }

    @Test
    fun namesAndPathsThatCannotGoIntoTheUnitAreRefused() {
        assertEquals(1, service("install", "/tmp/solr-10.0.0.tgz", "--service-name", "a b").code)
        assertEquals(1, service("install", "/tmp/solr-10.0.0.tgz", "--user", "Root:x").code)
        assertEquals(1, service("install", "/tmp/solr-10.0.0.tgz", "--var-dir", "relative/dir").code)
        assertEquals(1, service("install", "/tmp/solr-10.0.0.tgz", "--var-dir", "/var/so lr").code)
        assertEquals(1, service("install", "/tmp/solr-10.0.0.tgz", "-p", "70000").code)
        assertContains(service("install", "/tmp/solr-10.0.0.tgz", "--var-dir", "/").err, "--var-dir")
        assertContains(service("install", "/tmp/solr-10.0.0.tgz", "--var-dir", "/var/").err, "--var-dir")
        assertTrue(host.ops.isEmpty())
    }

    @Test
    fun anExistingServiceNeedsUpgrade() {
        host.files["/etc/systemd/system/solr.service"] = "old unit"
        val refused = service("install", "/tmp/solr-10.0.0.tgz")
        assertEquals(1, refused.code)
        assertContains(refused.err, "already exists! Perhaps Solr is already setup as a service on this host? To upgrade Solr use the --upgrade option.")
        assertTrue(host.ops.isEmpty())

        host.files["/etc/default/solr.yaml"] = "solr.port: 9000\n"
        host.users += "solr"
        val result = service("install", "/tmp/solr-10.0.0.tgz", "--upgrade")
        assertEquals(0, result.code, result.all)
        assertEquals("stop solr.service", host.systemctlCalls.first())
        assertEquals("solr.port: 9000\n", host.files["/etc/default/solr.yaml"])
        assertContains(result.out, "/etc/default/solr.yaml already exists. Skipping install ...")
        assertFalse(host.ops.any { it.startsWith("useradd") })
    }

    @Test
    fun anExtractedInstallationAndANonLinkAreLeftAlone() {
        host.dirs += "/opt/solr-10.0.0"
        host.files["/opt/solr-10.0.0/server/resources/log4j2.xml"] = "<Configuration/>"
        host.dirs += "/opt/solr"
        val result = service("install", "/tmp/solr-10.0.0.tgz")
        assertEquals(0, result.code, result.all)
        assertFalse(host.ops.any { it.startsWith("extract") })
        assertContains(result.out, "WARNING: /opt/solr-10.0.0 already exists! Skipping extract ...")
        assertContains(result.out, "WARNING: /opt/solr is not symlink! Skipping symlink update ...")
        assertFalse("/opt/solr" in host.links)
    }

    @Test
    fun anOldSymlinkIsReplaced() {
        host.links["/opt/solr"] = "/opt/solr-9.0.0"
        assertEquals(0, service("install", "/tmp/solr-10.0.0.tgz").code)
        assertBefore("delete /opt/solr", "link /opt/solr -> /opt/solr-10.0.0")
    }

    @Test
    fun startingNeedsJava() {
        platform.missingExecutables += "java"
        val result = service("install", "/tmp/solr-10.0.0.tgz")
        assertEquals(1, result.code)
        assertContains(result.err, "Solr requires java, please install or set JAVA_HOME properly")
        assertTrue(host.ops.isEmpty())
        assertEquals(0, service("install", "/tmp/solr-10.0.0.tgz", "--no-start").code)
    }

    @Test
    fun uninstallRemovesTheUnitAndTheLinkAndKeepsTheData() {
        assertEquals(0, service("install", "/tmp/solr-10.0.0.tgz").code)
        host.ops.clear()
        val result = service("uninstall")
        assertEquals(0, result.code, result.all)
        assertEquals(listOf("stop solr.service", "disable solr.service", "daemon-reload"), host.systemctlCalls)
        assertFalse("/etc/systemd/system/solr.service" in host.files)
        assertFalse("/opt/solr" in host.links)
        assertTrue("/etc/default/solr.yaml" in host.files)
        assertContains(result.out, "Service solr uninstalled.")
        assertContains(result.out, "/var/solr")
    }

    @Test
    fun uninstallOfAnUnknownServiceFails() {
        val result = service("uninstall", "--service-name", "other")
        assertEquals(1, result.code)
        assertContains(result.err, "/etc/systemd/system/other.service not found")
        assertTrue(host.ops.isEmpty())
    }

    @Test
    fun withoutSystemdThereIsNoServiceCommand() {
        platform.serviceHost = null
        val result = service("install", "/tmp/solr-10.0.0.tgz")
        assertEquals(1, result.code)
        assertContains(result.err, "service")
    }
}
