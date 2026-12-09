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

import kotlin.random.Random
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertTrue
import kotlin.time.Clock
import kotlin.time.Duration.Companion.days
import kotlin.time.Instant
import kotlinx.coroutines.runBlocking
import kotlinx.io.buffered
import kotlinx.io.files.Path
import kotlinx.io.files.SystemFileSystem
import kotlinx.io.files.SystemTemporaryDirectory
import kotlinx.io.writeString
import org.apache.solr.cli.platform.CertificateInfo
import org.apache.solr.cli.runCli
import org.apache.solr.cli.settings.MapSource
import org.apache.solr.cli.settings.Settings
import org.apache.solr.cli.testing.FakePlatformServices
import org.apache.solr.cli.tls.certificateExpiryWarnings

class TlsCommandTest {

    private val platform = FakePlatformServices()
    private val pem = Path(SystemTemporaryDirectory, "solr-cli-ca-${Random.nextLong().toULong()}.pem")
    private val now = Instant.parse("2026-12-09T00:00:00Z")

    @AfterTest
    fun cleanUp() {
        if (SystemFileSystem.exists(pem)) SystemFileSystem.delete(pem)
    }

    private fun tls(vararg args: String, env: Map<String, String> = emptyMap()): Triple<Int, String, String> = runBlocking {
        val out = StringBuilder()
        val err = StringBuilder()
        val code = runCli(listOf("tls") + args, env = env, out = { out.append(it) }, err = { err.append(it) }, platform = platform)
        Triple(code, out.toString(), err.toString())
    }

    private fun certificate(daysLeft: Long, hasKey: Boolean = true) =
        CertificateInfo("solr-ssl", "CN=solr1", "CN=Example CA", (Clock.System.now() + daysLeft.days).toEpochMilliseconds(), hasKey)

    @Test
    fun createMakesStoresForTheHostsAndPrintsTheSettings() {
        val (code, out, err) = tls("create", "--dir", "/tmp/never-${Random.nextLong().toULong()}", "--hosts", "solr1.example.com,10.0.0.5", "--days", "90")
        assertEquals(0, code, out + err)
        assertEquals(listOf(listOf("solr1.example.com", "10.0.0.5")), platform.selfSignedHosts)
        assertContains(out, "subject=CN=solr1.example.com")
        assertContains(out, "solr.ssl.enabled: true")
        assertTrue(Regex("""solr\.ssl\.key-store-password: "[A-Za-z0-9]{20}"""").containsMatchIn(out), out)
    }

    @Test
    fun importCaAddsTheCertificatesToTheTrustStoreOfTheSettings() {
        SystemFileSystem.sink(pem).buffered().use { it.writeString("-----BEGIN CERTIFICATE-----\n") }
        val env = mapOf("SOLR_SSL_TRUST_STORE" to "/etc/solr/trust.p12", "SOLR_SSL_TRUST_STORE_PASSWORD" to "pw")
        val (code, out, err) = tls("import-ca", pem.toString(), "--alias", "corp", env = env)
        assertEquals(0, code, out + err)
        assertEquals(listOf(Triple("/etc/solr/trust.p12", pem.toString(), "corp")), platform.imports)
        assertContains(out, "Added CN=Example CA to /etc/solr/trust.p12.")
        assertContains(tls("import-ca", pem.toString()).third, "No trust store is set")
    }

    @Test
    fun infoShowsTheCertificatesAndWarnsAboutExpiry() {
        platform.stores["/k.p12"] = listOf(certificate(10))
        platform.stores["/t.p12"] = listOf(certificate(400, hasKey = false))
        val (code, out, err) = tls("info", env = mapOf("SOLR_SSL_KEY_STORE" to "/k.p12", "SOLR_SSL_TRUST_STORE" to "/t.p12"))
        assertEquals(0, code, out + err)
        assertContains(out, "Key store /k.p12:\n  solr-ssl: CN=solr1, issued by CN=Example CA, valid until")
        assertContains(out, "Warning: The certificate CN=solr1 of /k.p12 expires in 10 day(s)")
        assertContains(out, "Trust store /t.p12:")
    }

    @Test
    fun expiryIsWarnedAboutOnlyWithTlsOnAndNearTheEnd() = runBlocking {
        fun settings(enabled: Boolean) = Settings(listOf(MapSource(mapOf("solr.ssl.enabled" to enabled.toString(), "solr.ssl.key-store" to "/k.p12"))))
        val notAfter = now + 5.days
        platform.stores["/k.p12"] = listOf(CertificateInfo("a", "CN=a", "CN=a", notAfter.toEpochMilliseconds(), true))
        assertEquals(listOf("The certificate CN=a of /k.p12 expires in 5 day(s), on 2026-12-14."), certificateExpiryWarnings(settings(true), platform, now))
        assertEquals(emptyList(), certificateExpiryWarnings(settings(false), platform, now))
        platform.stores["/k.p12"] = listOf(CertificateInfo("a", "CN=a", "CN=a", (now - 1.days).toEpochMilliseconds(), true))
        assertContains(certificateExpiryWarnings(settings(true), platform, now).single(), "expired on 2026-12-08")
        platform.stores["/k.p12"] = listOf(CertificateInfo("a", "CN=a", "CN=a", (now + 60.days).toEpochMilliseconds(), true))
        assertEquals(emptyList(), certificateExpiryWarnings(settings(true), platform, now))
        platform.stores.clear()
        assertEquals(emptyList(), certificateExpiryWarnings(settings(true), platform, now), "an unreadable store is reported elsewhere")
    }
}
