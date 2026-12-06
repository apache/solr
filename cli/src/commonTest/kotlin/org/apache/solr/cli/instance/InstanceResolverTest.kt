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

package org.apache.solr.cli.instance

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull
import kotlinx.io.files.Path
import org.apache.solr.cli.domain.UrlScheme
import org.apache.solr.cli.settings.MapSource
import org.apache.solr.cli.settings.Settings

class InstanceResolverTest {

    private fun resolver(vararg values: Pair<String, String>, default: Path? = null) =
        InstanceResolver(Settings(listOf(MapSource(values.toMap()))), default)

    @Test
    fun localDerivesDirectoriesFromTheInstallDirSetting() {
        val context = resolver("solr.install.dir" to "/opt/solr").local()
        assertEquals(Path("/opt/solr"), context.installDir)
        assertEquals(Path("/opt/solr", "server"), context.serverDir)
        assertEquals(Path("/opt/solr", "server", "solr"), context.solrHome)
        assertEquals(Path("/opt/solr", "server", "logs"), context.logsDir)
        assertEquals(Path("/opt/solr", "bin"), context.pidDir)
        assertNull(context.dataHome)
        assertEquals(8983, context.port)
        assertEquals(UrlScheme.http, context.scheme)
        assertEquals("http://127.0.0.1:8983/solr", context.solrUrl)
    }

    @Test
    fun localFallsBackToTheLauncherLocation() {
        val context = resolver(default = Path("/launcher/solr")).local()
        assertEquals(Path("/launcher/solr"), context.installDir)
        assertEquals(Path("/launcher/solr", "server"), context.serverDir)
    }

    @Test
    fun installDirSettingWinsOverTheLauncherLocation() {
        val context = resolver("solr.install.dir" to "/opt/solr", default = Path("/launcher")).local()
        assertEquals(Path("/opt/solr"), context.installDir)
    }

    @Test
    fun localWithoutAnyInstallDirHasNoPathsButKeepsTheEndpoint() {
        val context = resolver("solr.port" to "8984").local()
        assertNull(context.installDir)
        assertNull(context.serverDir)
        assertNull(context.logsDir)
        assertNull(context.pidDir)
        assertEquals("http://127.0.0.1:8984/solr", context.solrUrl)
    }

    @Test
    fun explicitDirectoriesOverrideTheDerivedOnes() {
        val context = resolver(
            "solr.install.dir" to "/opt/solr",
            "solr.server.dir" to "/srv/server",
            "solr.home" to "/var/solr",
            "solr.data.home" to "/data/solr",
            "solr.logs.dir" to "/var/log/solr",
            "solr.pid.dir" to "/run/solr",
        ).local()
        assertEquals(Path("/srv/server"), context.serverDir)
        assertEquals(Path("/var/solr"), context.solrHome)
        assertEquals(Path("/data/solr"), context.dataHome)
        assertEquals(Path("/var/log/solr"), context.logsDir)
        assertEquals(Path("/run/solr"), context.pidDir)
    }

    @Test
    fun sslSwitchesSchemeAndUrlToHttps() {
        val context = resolver("solr.ssl.enabled" to "true", "solr.host" to "localhost").local()
        assertEquals(UrlScheme.https, context.scheme)
        assertEquals("https://localhost:8983/solr", context.solrUrl)
    }

    @Test
    fun installDirWithSpacesAndUnicode() {
        val install = "C:\\Program Files\\Solr Ö"
        val context = resolver("solr.install.dir" to install).local()
        assertEquals(install, context.installDir.toString())
        assertEquals(Path(install, "server", "logs"), context.logsDir)
        assertEquals(Path(install, "bin"), context.pidDir)
    }

    @Test
    fun remoteHasNoPathsAndTakesEndpointFromTheUrl() {
        val context = resolver("solr.install.dir" to "/opt/solr").remote("https://solr.example.com:8985/solr/")
        assertNull(context.installDir)
        assertNull(context.pidDir)
        assertEquals(8985, context.port)
        assertEquals(UrlScheme.https, context.scheme)
        assertEquals("https://solr.example.com:8985/solr", context.solrUrl)
    }

    @Test
    fun remoteUsesTheDefaultPortOfTheScheme() {
        assertEquals(443, resolver().remote("https://solr.example.com").port)
        assertEquals(80, resolver().remote("http://solr.example.com/").port)
    }
}
