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
import com.github.ajalt.clikt.parameters.options.help
import com.github.ajalt.clikt.parameters.options.required
import kotlinx.serialization.SerializationException
import kotlinx.serialization.json.JsonElement
import org.apache.solr.cli.http.SolrHttpClient
import org.apache.solr.cli.platform.platform
import org.apache.solr.cli.settings.SettingKeys
import org.apache.solr.cli.settings.settingOption
import org.apache.solr.cli.settings.settings
import org.apache.solr.cli.utils.SolrJson
import org.apache.solr.cli.utils.toPrettyString

/** Sends a GET request to any Solr API and prints the answer, formatted if it is JSON. */
internal class ApiCommand : SuspendingCliktCommand(name = "api") {

    override fun help(context: Context) = "Send a GET request to a Solr API and print the answer."

    private val solrUrl by settingOption("-s", "--solr-url", key = SettingKeys.URL, metavar = "url")
        .help("Full URL of the API, such as http://localhost:8983/solr/films/select?q=*:*")
        .required()

    private val credentials by settingOption("-u", "--credentials", key = SettingKeys.CREDENTIALS, metavar = "user[:password]")
        .help("Credentials as username:password; at a terminal, a username alone asks for the password.")

    override suspend fun run() {
        val settings = settings().withOverrides(listOfNotNull(credentials?.let { SettingKeys.CREDENTIALS.key to it }).toMap())
        val body = SolrHttpClient(platform().httpEngine(settings), settings).use { it.get(solrUrl).body }
        val json = try {
            SolrJson.parseToJsonElement(body)
        } catch (_: SerializationException) {
            null
        }
        echo(json?.toPrettyString<JsonElement>() ?: body)
    }
}
