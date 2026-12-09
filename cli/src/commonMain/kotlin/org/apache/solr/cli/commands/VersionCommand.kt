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
import com.github.ajalt.clikt.core.Context
import com.github.ajalt.clikt.parameters.groups.provideDelegate
import com.github.ajalt.clikt.parameters.options.help
import kotlinx.io.files.Path
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import org.apache.solr.cli.http.SolrHttpClient
import org.apache.solr.cli.options.OutputFormat
import org.apache.solr.cli.options.outputFormatOption
import org.apache.solr.cli.utils.toPrettyString
import org.apache.solr.cli.http.normalizeSolrUrl
import org.apache.solr.cli.instance.InstanceOptions
import org.apache.solr.cli.instance.SolrVersion
import org.apache.solr.cli.platform.platform
import org.apache.solr.cli.settings.SettingKeys
import org.apache.solr.cli.settings.settingOption
import org.apache.solr.cli.settings.settings
import org.apache.solr.cli.utils.SolrJson

/**
 * Prints the version of the Solr installation the CLI belongs to and, with `--solr-url`, the
 * version of that Solr.
 */
internal class VersionCommand : SuspendingCliktCommand(name = "version") {

    override fun help(context: Context) = "Print the version of the CLI's Solr installation and, with --solr-url, of a running Solr."

    private val instance by InstanceOptions(
        settings = { settings() },
        defaultInstallDir = { platform().defaultInstallDir?.let(::Path) },
    )

    private val solrUrl by settingOption("-s", "--solr-url", key = SettingKeys.URL, metavar = "url")
        .help("Also print the version of the Solr at this URL.")

    private val credentials by settingOption("-u", "--credentials", key = SettingKeys.CREDENTIALS, metavar = "user[:password]")
        .help("Credentials as username:password; at a terminal, a username alone asks for the password.")

    private val output by outputFormatOption()

    override suspend fun run() {
        val client = SolrVersion.require(instance.context().installDir).toString()
        val url = solrUrl
        if (output == OutputFormat.JSON) {
            val server = url?.let { serverVersion(it) }
            echo(buildJsonObject { put("client", client); if (url != null) put("server", server) }.toPrettyString<JsonObject>())
            return
        }
        echo("Client version: $client")
        if (url == null) return
        echo("Server version: ${serverVersion(url) ?: "unknown"}")
    }

    private suspend fun serverVersion(url: String): String? {
        val settings = settings().withOverrides(listOfNotNull(credentials?.let { SettingKeys.CREDENTIALS.key to it }).toMap())
        val info = SolrHttpClient(platform().httpEngine(settings), settings).use {
            SolrJson.parseToJsonElement(it.get("${normalizeSolrUrl(url)}/admin/info/system").body) as JsonObject
        }
        return ((info["lucene"] as? JsonObject)?.get("solr-impl-version") as? JsonPrimitive)?.content
    }
}

/** The first line of `version` and `--version`. */
internal fun clientVersionLine(installDir: Path?) = "Client version: ${SolrVersion.require(installDir)}"
