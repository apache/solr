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

package org.apache.solr.cli.e2e

import java.io.File
import java.util.concurrent.TimeUnit
import javax.net.ssl.SSLException
import kotlin.test.Test
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

/**
 * Port of the CATS `SslTest`, for now the case that `start` alone covers: a node serving HTTPS
 * with a keystore from the environment. The cases that need the CLI's own HTTPS client come with
 * the commands that use it.
 */
class SslE2ETest : SolrCliTestBase() {

    /** A self-signed PKCS12 keystore made with the JDK's keytool. */
    private fun createKeystore(name: String, dnsName: String, ip: String): File {
        val keystore = File(testDir, "ssl/$name.keystore.p12").also { it.parentFile.mkdirs() }
        val keytool = File(System.getProperty("java.home"), "bin/keytool").path
        val process = ProcessBuilder(
            keytool, "-genkeypair", "-alias", name, "-keyalg", "RSA", "-keysize", "2048",
            "-keypass", SECRET, "-storepass", SECRET, "-validity", "9999",
            "-keystore", keystore.path, "-storetype", "PKCS12",
            "-ext", "SAN=DNS:$dnsName,IP:$ip", "-dname", "CN=$dnsName, OU=Organizational Unit, O=Organization",
        ).redirectErrorStream(true).start()
        val output = process.inputStream.bufferedReader().readText()
        check(process.waitFor(1, TimeUnit.MINUTES) && process.exitValue() == 0) { "keytool failed: $output" }
        return keystore
    }

    private fun https(path: String, trustStore: File? = null) =
        Http.request("https://localhost:${port("SOLR_PORT")}$path", trustStore = trustStore, password = SECRET)

    @Test
    fun startSolrWithSsl() {
        val keystore = createKeystore("solr-ssl", "localhost", "127.0.0.1")
        val secured = cli.withEnv(
            "SOLR_SSL_ENABLED" to "true",
            "SOLR_SSL_KEY_STORE" to keystore.path,
            "SOLR_SSL_KEY_STORE_PASSWORD" to SECRET,
            "SOLR_SSL_TRUST_STORE" to keystore.path,
            "SOLR_SSL_TRUST_STORE_PASSWORD" to SECRET,
            "SOLR_SSL_NEED_CLIENT_AUTH" to "false",
            "SOLR_SSL_WANT_CLIENT_AUTH" to "false",
            "SOLR_HOST_ADVERTISE" to "localhost",
        )
        secured.run("start").assertContains("Started Solr server on port \${SOLR_PORT}")

        // the CLI trusts the node through the trust store of the nodes
        secured.run("create -c made_by_cli -s https://localhost:\${SOLR_PORT}/solr")
        https("/solr/made_by_cli/select?q=*:*", keystore).assertContains("\"numFound\":0")

        val create = Http.request(
            "https://localhost:${port("SOLR_PORT")}/api/collections",
            "POST",
            """{"name":"test","config":"_default","numShards":2,"replicationFactor":1}""".encodeToByteArray(),
            trustStore = keystore,
            password = SECRET,
        )
        create.assertStatus(200)
        https("/solr/test/select?q=*:*", keystore).assertContains("\"numFound\":0")

        // the certificate is self-signed, so a client that does not trust it cannot connect
        val refused = assertFailsWith<Exception> { https("/solr/test/select?q=*:*") }
        assertTrue(refused is SSLException || refused.cause is SSLException, refused.toString())
    }

    private companion object {
        const val SECRET = "secret"
    }
}
