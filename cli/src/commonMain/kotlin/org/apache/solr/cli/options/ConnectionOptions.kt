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

package org.apache.solr.cli.options

import com.github.ajalt.clikt.core.BaseCliktCommand
import com.github.ajalt.clikt.core.CliktError
import com.github.ajalt.clikt.parameters.groups.OptionGroup
import com.github.ajalt.clikt.parameters.options.help
import com.github.ajalt.clikt.parameters.options.default
import com.github.ajalt.clikt.parameters.types.int
import org.apache.solr.cli.data.SystemData
import org.apache.solr.cli.http.SolrHttpClient
import org.apache.solr.cli.http.ZkAddress
import org.apache.solr.cli.platform.platform
import org.apache.solr.cli.settings.SettingKeys
import org.apache.solr.cli.settings.Settings
import org.apache.solr.cli.settings.settingOption
import org.apache.solr.cli.settings.settings

/**
 * How a command reaches a running Solr: over HTTP ([httpClient]) or through its ZooKeeper
 * ([zkHost]). Every value resolves flag, environment variable, config file.
 */
internal class ConnectionOptions(
    private val command: BaseCliktCommand<*>,
) : OptionGroup(name = "Connection Options") {

    private val zkHostOption by settingOption("-z", "--zk-host", key = SettingKeys.ZK_HOST, metavar = "url")
        .help("ZooKeeper connection string.")

    private val solrUrlOption by settingOption("-s", "--solr-url", key = SettingKeys.URL, metavar = "url")
        .help("Base Solr URL, which can be used to determine the zk-host if that's not known.")

    private val credentialsOption by settingOption("-u", "--credentials", key = SettingKeys.CREDENTIALS, metavar = "user:password")
        .help("Credentials in the format username:password. Example: --credentials solr:SolrRocks")

    /** Timeout in milliseconds for ZooKeeper client connections. */
    val timeout: Int by settingOption("--timeout", key = SettingKeys.ZK_CLIENT_TIMEOUT_MS, metavar = "ms")
        .help("Timeout in milliseconds to use for ZooKeeper client connections.")
        .int()
        .default(SettingKeys.ZK_CLIENT_TIMEOUT_MS.default!!)

    val zkHost: String? get() = zkHostOption
    val solrUrl: String? get() = solrUrlOption
    val credentials: String? get() = credentialsOption

    /** The command's settings with the connection flags applied. */
    fun effectiveSettings(): Settings {
        val explicit = buildMap {
            solrUrlOption?.let { put(SettingKeys.URL.key, it) }
            credentialsOption?.let { put(SettingKeys.CREDENTIALS.key, it) }
            zkHostOption?.let { put(SettingKeys.ZK_HOST.key, it) }
        }
        return command.settings().withOverrides(explicit)
    }

    /** A client for the Solr named by `--solr-url`; the caller closes it. */
    fun httpClient(): SolrHttpClient = SolrHttpClient(command.platform().httpEngine(), effectiveSettings())

    /**
     * The ZooKeeper connection string: `--zk-host` if given, otherwise the one the Solr at
     * `--solr-url` reports.
     */
    suspend fun getZkHost(): String {
        zkHostOption?.let { return ZkAddress(it).connectionString }
        if (solrUrlOption == null) throw CliktError("Either --zk-host or --solr-url has to be provided.")
        return httpClient().use { client ->
            val info = client.getJson("${client.baseUrl}/admin/info/system", SystemData.serializer())
            info.zkHost.takeIf { it.isNotBlank() }
                ?: throw CliktError("The Solr at $solrUrlOption runs without ZooKeeper; use a SolrCloud node or --zk-host.")
        }
    }
}
