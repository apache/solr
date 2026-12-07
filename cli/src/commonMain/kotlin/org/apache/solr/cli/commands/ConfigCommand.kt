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
import com.github.ajalt.clikt.core.UsageError
import com.github.ajalt.clikt.parameters.options.default
import com.github.ajalt.clikt.parameters.options.flag
import com.github.ajalt.clikt.parameters.options.help
import com.github.ajalt.clikt.parameters.options.option
import com.github.ajalt.clikt.parameters.options.required
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.intOrNull
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.put
import kotlinx.serialization.json.putJsonObject
import org.apache.solr.cli.EchoUtils.debug
import org.apache.solr.cli.EchoUtils.info
import org.apache.solr.cli.EchoUtils.success
import org.apache.solr.cli.http.SolrApiError
import org.apache.solr.cli.http.SolrApiException
import org.apache.solr.cli.http.SolrHttpClient
import org.apache.solr.cli.http.normalizeSolrUrl
import org.apache.solr.cli.instance.InstanceResolver
import org.apache.solr.cli.platform.platform
import org.apache.solr.cli.settings.SettingKeys
import org.apache.solr.cli.settings.Settings
import org.apache.solr.cli.settings.settingOption
import org.apache.solr.cli.settings.settings
import org.apache.solr.cli.utils.SolrJson

/** Sets or unsets a property of a collection's configuration through the Config API. */
internal class ConfigCommand : SuspendingCliktCommand(name = "config") {

    override fun help(context: Context) = "Set or unset a property of a collection's configuration with the Config API."

    private val collection by option("-c", "--name", metavar = "collection")
        .help("Name of the collection.")
        .required()

    private val action by option("--action", metavar = "action")
        .help("Config API action: set-property, unset-property, set-user-property or unset-user-property.")
        .default("set-property")

    private val property by option("--property", metavar = "name")
        .help("Name of the property, such as updateHandler.autoCommit.maxDocs.")
        .required()

    private val value by option("--value", metavar = "value")
        .help("Value of the property; not needed for the unset actions.")

    private val solrUrl by settingOption("-s", "--solr-url", key = SettingKeys.URL, metavar = "url")
        .help("Base Solr URL. Defaults to the local Solr on solr.port.")

    private val credentials by settingOption("-u", "--credentials", key = SettingKeys.CREDENTIALS, metavar = "user:password")
        .help("Credentials in the format username:password.")

    private val verbose by option("-v", "--verbose").help("Print the request body.").flag()

    override suspend fun run() {
        val value = value
        if ("unset-" !in action && value == null) throw UsageError("'value' is a required option.")

        val settings = settings().withOverrides(listOfNotNull(credentials?.let { SettingKeys.CREDENTIALS.key to it }).toMap())
        val baseUrl = solrUrl?.let(::normalizeSolrUrl) ?: localSolrUrl(settings)
        val body = buildJsonObject {
            if (value != null) putJsonObject(action) { put(property, value) } else put(action, property)
        }.toString()
        val url = "$baseUrl/$collection/config"
        info("POSTing request to Config API: $url")
        debug(verbose) { body }

        val status = try {
            SolrHttpClient(platform().httpEngine(), settings).use { client ->
                val answer = SolrJson.parseToJsonElement(client.post(url, body).body).jsonObject
                answer["responseHeader"]?.jsonObject?.get("status")?.jsonPrimitive?.intOrNull to answer.toString()
            }
        } catch (e: SolrApiException) {
            val error = e.error
            if (error !is SolrApiError.Http) throw e
            null to error.body
        }
        if (status.first != 0) throw CliktError("Failed to $action property due to:\n${status.second}")
        success(if (value != null) "Successfully $action $property to $value" else "Successfully $action $property")
    }

    private fun localSolrUrl(settings: Settings): String {
        val url = InstanceResolver(settings, null).local().solrUrl
        echo("Neither --solr-url nor SOLR_URL given, so assuming solr url is ${url.removeSuffix("/solr")}.", err = true)
        return url
    }
}
