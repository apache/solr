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
import com.github.ajalt.clikt.parameters.arguments.argument
import com.github.ajalt.clikt.parameters.arguments.help
import com.github.ajalt.clikt.parameters.options.default
import com.github.ajalt.clikt.parameters.options.help
import com.github.ajalt.clikt.parameters.options.option
import com.github.ajalt.clikt.parameters.options.split
import com.github.ajalt.clikt.parameters.types.int
import com.github.ajalt.clikt.parameters.types.restrictTo
import kotlin.time.Clock
import kotlin.time.Instant
import kotlinx.io.files.Path
import kotlinx.io.files.SystemFileSystem
import org.apache.solr.cli.example.SecureExample
import org.apache.solr.cli.platform.platform
import org.apache.solr.cli.settings.SettingKeys
import org.apache.solr.cli.settings.settings
import org.apache.solr.cli.tls.expiryWarning

/** `solr tls`: the key and trust stores of TLS. */
internal class TlsCommand : CommandGroup(name = "tls") {
    override fun help(context: Context) =
        "Create a self-signed key store for TLS, import the certificate of a certificate authority into the trust store, and show the certificates with their expiry."
}

internal class TlsCreateCommand : SuspendingCliktCommand(name = "create") {

    override fun help(context: Context) =
        "Create a self-signed certificate in a new PKCS12 key store, a trust store holding it and cert.pem for clients, " +
            "and print the settings that turn TLS on with them. For production, use a certificate a certificate authority signed."

    private val dir by option("--dir", metavar = "dir").help("Directory for the stores; it must not hold any yet.").default("solr-tls")

    private val hosts by option("--hosts", metavar = "hosts")
        .help("Host names and IP addresses the certificate is valid for, separated by commas.")
        .split(",")
        .default(listOf("localhost", "127.0.0.1"))

    private val days by option("--days", metavar = "days").help("How many days the certificate is valid.").int().restrictTo(min = 1).default(365)

    override suspend fun run() {
        val platform = platform()
        val directory = platform.absolutePath(dir)
        val keyStore = Path(directory, "solr-ssl.keystore.p12")
        if (SystemFileSystem.exists(keyStore)) throw CliktError("$keyStore exists; choose another --dir.")
        val password = SecureExample.password()
        echo(platform.createSelfSignedStores(directory, password, hosts.map { it.trim() }.filter { it.isNotEmpty() }, days))
        val trustStore = Path(directory, "solr-ssl.truststore.p12")
        echo(
            """

            |Add these settings to the config file to turn TLS on; the password protects both stores:
            |
            |solr.ssl.enabled: true
            |solr.ssl.key-store: "$keyStore"
            |solr.ssl.key-store-password: "$password"
            |solr.ssl.trust-store: "$trustStore"
            |solr.ssl.trust-store-password: "$password"
            """.trimMargin().trimStart('\n'),
        )
    }
}

internal class TlsImportCaCommand : SuspendingCliktCommand(name = "import-ca") {

    override fun help(context: Context) =
        "Add the certificates of a PEM file, such as of your certificate authority, to the trust store of solr.ssl.trust-store, " +
            "which is created if it does not exist. Restart the nodes to use it."

    private val pem by argument("pem-file").help("The PEM file with one or more certificates.")

    private val alias by option("--alias", metavar = "name").help("Name of the entry in the trust store.").default("ca")

    override suspend fun run() {
        val settings = settings()
        val trustStore = settings.getOrNull(SettingKeys.SSL_TRUST_STORE)
            ?: throw CliktError("No trust store is set; set solr.ssl.trust-store and solr.ssl.trust-store-password.")
        val password = settings.getOrNull(SettingKeys.SSL_TRUST_STORE_PASSWORD)
            ?: throw CliktError("The trust store needs a password; set solr.ssl.trust-store-password.")
        if (!SystemFileSystem.exists(Path(pem))) throw CliktError("$pem does not exist.")
        val subjects = platform().importCertificates(trustStore, settings[SettingKeys.SSL_TRUST_STORE_TYPE], password, pem, alias)
        subjects.forEach { echo("Added $it to $trustStore.") }
    }
}

internal class TlsInfoCommand : SuspendingCliktCommand(name = "info") {

    override fun help(context: Context) =
        "Show the certificates of the key and trust stores of the settings, with when they expire."

    override suspend fun run() {
        val settings = settings()
        val stores = listOfNotNull(
            settings.getOrNull(SettingKeys.SSL_KEY_STORE)?.let { Triple("Key store", it, settings[SettingKeys.SSL_KEY_STORE_TYPE] to settings.getOrNull(SettingKeys.SSL_KEY_STORE_PASSWORD)) },
            settings.getOrNull(SettingKeys.SSL_TRUST_STORE)?.let { Triple("Trust store", it, settings[SettingKeys.SSL_TRUST_STORE_TYPE] to settings.getOrNull(SettingKeys.SSL_TRUST_STORE_PASSWORD)) },
        )
        if (stores.isEmpty()) throw CliktError("No key or trust store is set; set solr.ssl.key-store or solr.ssl.trust-store.")
        val now = Clock.System.now()
        stores.forEachIndexed { index, (label, path, typeAndPassword) ->
            if (index > 0) echo()
            echo("$label $path:")
            platform().certificates(path, typeAndPassword.first, typeAndPassword.second).forEach { certificate ->
                val until = Instant.fromEpochMilliseconds(certificate.notAfterMillis).toString().substringBefore('T')
                echo("  ${certificate.alias}: ${certificate.subject}, issued by ${certificate.issuer}, valid until $until")
                if (certificate.hasKey) expiryWarning(path, certificate, now)?.let { echo("    Warning: $it") }
            }
        }
    }
}
