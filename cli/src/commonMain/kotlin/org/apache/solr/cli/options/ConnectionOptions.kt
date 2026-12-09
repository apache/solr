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
import com.github.ajalt.clikt.core.Context
import com.github.ajalt.clikt.core.UsageError
import com.github.ajalt.clikt.parameters.groups.OptionGroup
import com.github.ajalt.clikt.parameters.options.default
import com.github.ajalt.clikt.parameters.options.help
import com.github.ajalt.clikt.parameters.options.option
import com.github.ajalt.clikt.parameters.types.int
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.contentOrNull
import kotlinx.serialization.json.jsonObject
import org.apache.solr.cli.commands.assumeLocalSolrUrl
import org.apache.solr.cli.http.SolrHttpClient
import org.apache.solr.cli.http.ZkAddress
import org.apache.solr.cli.http.normalizeSolrUrl
import org.apache.solr.cli.platform.platform
import org.apache.solr.cli.settings.SettingKeys
import org.apache.solr.cli.settings.Settings
import org.apache.solr.cli.settings.settingOption
import org.apache.solr.cli.settings.settings
import org.apache.solr.cli.utils.SolrJson
import org.apache.solr.cli.zk.ZkClient

/**
 * How a command reaches a running Solr: over HTTP ([solrUrl]) or through its ZooKeeper
 * ([zkHost]). At most one of `--zk-host`, `--solr-url` and `--solr-connection` may be given;
 * without any, `solr.zk.host` and then `solr.url` are used, and the local Solr last of all.
 */
internal class ConnectionOptions(
    private val command: BaseCliktCommand<*>,
) : OptionGroup(name = "Connection Options") {

    private val zkHostFlag by option("-z", "--zk-host", metavar = "host:port")
        .help("ZooKeeper connection string, with an optional chroot. Overrides solr.zk.host.")

    private val solrUrlFlag by option("-s", "--solr-url", metavar = "url")
        .help("Base URL of a Solr node, such as http://localhost:8983. Overrides solr.url.")

    private val connectionFlag by option("--solr-connection", metavar = "url|zk-host")
        .help("A Solr URL or a ZooKeeper connection string, whichever is at hand.")

    private val credentials by settingOption("-u", "--credentials", key = SettingKeys.CREDENTIALS, metavar = "user[:password]")
        .help("Credentials as username:password; at a terminal, a username alone asks for the password.")

    /** Timeout in milliseconds for ZooKeeper client connections. */
    val timeout: Int by settingOption("--timeout", key = SettingKeys.ZK_CLIENT_TIMEOUT_MS, metavar = "ms")
        .help("Timeout in milliseconds to use for ZooKeeper client connections.")
        .int()
        .default(SettingKeys.ZK_CLIENT_TIMEOUT_MS.default!!)

    private sealed interface Target {
        data class Url(val url: String) : Target
        data class Zk(val host: String) : Target
    }

    private val target: Target? by lazy {
        val settings = command.settings()
        when {
            connectionFlag != null -> connectionFlag!!.let { if (isUrl(it)) Target.Url(normalizeSolrUrl(it)) else Target.Zk(it) }
            zkHostFlag != null -> Target.Zk(zkHostFlag!!)
            solrUrlFlag != null -> Target.Url(normalizeSolrUrl(solrUrlFlag!!))
            settings.getOrNull(SettingKeys.ZK_HOST) != null -> Target.Zk(settings[SettingKeys.ZK_HOST])
            settings.getOrNull(SettingKeys.URL) != null -> Target.Url(normalizeSolrUrl(settings[SettingKeys.URL]))
            else -> null
        }
    }

    /** Credentials the user typed in, which win over `--credentials`; set before the first connection. */
    var promptedCredentials: String? = null

    /** The command's settings with the typed in credentials or the credentials flag applied. */
    fun effectiveSettings(): Settings =
        command.settings().withOverrides(listOfNotNull((promptedCredentials ?: credentials)?.let { SettingKeys.CREDENTIALS.key to it }).toMap())

    /** A client for Solr's HTTP APIs; the caller closes it. */
    fun httpClient(): SolrHttpClient = effectiveSettings().let { SolrHttpClient(command.platform().httpEngine(it), it) }

    /** Refuses more than one connection flag before the command runs. */
    override fun postValidate(context: Context) {
        super.postValidate(context)
        val given = listOfNotNull(
            zkHostFlag?.let { "--zk-host" },
            solrUrlFlag?.let { "--solr-url" },
            connectionFlag?.let { "--solr-connection" },
        )
        if (given.size > 1) {
            throw UsageError("Only one of these options can be given, they are mutually exclusive: ${given.joinToString(", ")}")
        }
    }

    /**
     * The base URL of a Solr node, such as `http://h:8983/solr`: the one given, a live node of the
     * ZooKeeper given, or the local Solr.
     */
    suspend fun solrUrl(): String = when (val target = target) {
        is Target.Url -> target.url
        is Target.Zk -> zkClient(target.host).use { liveNodeUrl(it, target.host) }
        null -> command.assumeLocalSolrUrl(effectiveSettings())
    }

    /** The ZooKeeper connection string: the one given, or the one the Solr given (or the local one) uses. */
    suspend fun zkHost(): String = when (val target = target) {
        is Target.Zk -> ZkAddress(target.host).connectionString
        is Target.Url -> zkHostOf(target.url)
        null -> zkHostOf(command.assumeLocalSolrUrl(effectiveSettings()))
    }

    /** A client of the ZooKeeper at [host], such as [zkHost] returned; the caller closes it. */
    suspend fun zkClient(host: String, compressionMinBytes: Int = -1): ZkClient =
        command.platform().zkClient(
            ZkAddress(host).connectionString,
            timeout,
            compressionMinBytes,
            effectiveSettings().getOrNull(SettingKeys.ZK_CREDS_AND_ACLS).orEmpty(),
        )

    private suspend fun zkHostOf(solrUrl: String): String = httpClient().use { client ->
        val info = SolrJson.parseToJsonElement(client.get("$solrUrl/admin/info/system").body).jsonObject
        (info["zkHost"] as? JsonPrimitive)?.contentOrNull?.takeIf { it.isNotBlank() }
            ?: throw CliktError("The Solr at $solrUrl runs without ZooKeeper; use a SolrCloud node or --zk-host.")
    }

    private suspend fun liveNodeUrl(zk: ZkClient, host: String): String {
        val node = zk.children("/live_nodes").minOrNull()
            ?: throw CliktError("No live Solr nodes found in ZooKeeper at $host.")
        val props = zk.data("/clusterprops.json")?.decodeToString()?.takeIf { it.isNotBlank() }
        val scheme = props?.let { (SolrJson.parseToJsonElement(it).jsonObject["urlScheme"] as? JsonPrimitive)?.contentOrNull } ?: "http"
        return nodeUrl(node, scheme)
    }

    private fun isUrl(value: String) = value.startsWith("http://", ignoreCase = true) || value.startsWith("https://", ignoreCase = true)
}

/** The base URL of the live node [node], such as `127.0.0.1:8983_solr`: `http://127.0.0.1:8983/solr`. */
internal fun nodeUrl(node: String, scheme: String = "http"): String {
    val hostPort = node.substringBefore('_')
    val context = node.substringAfter('_', "").replace('_', '/')
    return "$scheme://$hostPort" + if (context.isEmpty()) "" else "/$context"
}
