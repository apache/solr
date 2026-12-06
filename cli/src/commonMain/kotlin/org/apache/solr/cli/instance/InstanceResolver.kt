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

import io.ktor.http.URLProtocol
import io.ktor.http.Url
import kotlinx.io.files.Path
import org.apache.solr.cli.domain.UrlScheme
import org.apache.solr.cli.settings.SettingKeys
import org.apache.solr.cli.settings.Settings

/**
 * Turns [settings] into an [InstanceContext]. This is the only place that derives default
 * directories, so commands never read the environment themselves.
 *
 * @param defaultInstallDir install directory to use if the settings do not name one, normally
 * the directory the launcher belongs to
 */
internal class InstanceResolver(
    private val settings: Settings,
    private val defaultInstallDir: Path? = null,
) {

    fun local(): InstanceContext {
        val installDir = settings.getOrNull(SettingKeys.INSTALL_DIR)?.let(::Path) ?: defaultInstallDir
        val serverDir = settings.getOrNull(SettingKeys.SERVER_DIR)?.let(::Path)
            ?: installDir?.let { Path(it, "server") }
        val port = settings[SettingKeys.PORT]
        val scheme = if (settings[SettingKeys.SSL_ENABLED]) UrlScheme.https else UrlScheme.http
        return InstanceContext(
            installDir = installDir,
            serverDir = serverDir,
            solrHome = settings.getOrNull(SettingKeys.HOME)?.let(::Path) ?: serverDir?.let { Path(it, "solr") },
            dataHome = settings.getOrNull(SettingKeys.DATA_HOME)?.let(::Path),
            logsDir = settings.getOrNull(SettingKeys.LOGS_DIR)?.let(::Path) ?: serverDir?.let { Path(it, "logs") },
            pidDir = settings.getOrNull(SettingKeys.PID_DIR)?.let(::Path) ?: installDir?.let { Path(it, "bin") },
            port = port,
            scheme = scheme,
            solrUrl = "${scheme.name}://${settings[SettingKeys.HOST]}:$port/solr",
        )
    }

    fun remote(url: String): InstanceContext {
        val trimmed = url.trim().trimEnd('/')
        val parsed = try {
            Url(trimmed)
        } catch (e: Exception) {
            throw IllegalArgumentException("Invalid Solr URL '$url'", e)
        }
        require(parsed.host.isNotEmpty()) { "Invalid Solr URL '$url': no host" }
        return InstanceContext(
            installDir = null,
            serverDir = null,
            solrHome = null,
            dataHome = null,
            logsDir = null,
            pidDir = null,
            port = parsed.port,
            scheme = if (parsed.protocol == URLProtocol.HTTPS) UrlScheme.https else UrlScheme.http,
            solrUrl = trimmed,
        )
    }
}
