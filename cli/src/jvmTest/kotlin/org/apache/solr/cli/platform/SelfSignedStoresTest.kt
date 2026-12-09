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

package org.apache.solr.cli.platform

import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.attribute.AclEntryType
import java.nio.file.attribute.AclFileAttributeView
import java.nio.file.attribute.PosixFilePermissions
import java.security.KeyStore
import java.security.cert.X509Certificate
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertTrue
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.io.TempDir

class SelfSignedStoresTest {

    @TempDir
    lateinit var tmp: Path

    private fun load(file: Path, password: String) =
        KeyStore.getInstance("PKCS12").apply { Files.newInputStream(file).use { load(it, password.toCharArray()) } }

    @Test
    fun theTrustStoreTrustsTheCertificateOfTheKeyStoreForLocalhost() = runBlocking {
        val dir = tmp.resolve("my tls")
        val description = JvmPlatformServices.createSelfSignedStores(dir.toString(), "Passw0rdOfTheTest")

        val keyStore = load(dir.resolve("solr-ssl.keystore.p12"), "Passw0rdOfTheTest")
        assertTrue(keyStore.isKeyEntry("solr-ssl"))
        val certificate = keyStore.getCertificate("solr-ssl") as X509Certificate
        val names = certificate.subjectAlternativeNames.map { it[1].toString() }
        assertEquals(setOf("localhost", "127.0.0.1"), names.toSet())
        assertEquals(certificate, load(dir.resolve("solr-ssl.truststore.p12"), "Passw0rdOfTheTest").getCertificate("solr-ssl"))
        assertTrue(Files.readString(dir.resolve("cert.pem")).startsWith("-----BEGIN CERTIFICATE-----"))
        assertContains(description, "CN=localhost")
    }

    @Test
    fun onlyTheOwnerCanReadTheStores() = runBlocking {
        val dir = tmp.resolve("tls")
        JvmPlatformServices.createSelfSignedStores(dir.toString(), "Passw0rdOfTheTest")
        val files = listOf("solr-ssl.keystore.p12", "solr-ssl.truststore.p12", "cert.pem").map(dir::resolve)
        if ("posix" in dir.fileSystem.supportedFileAttributeViews()) {
            files.forEach { assertEquals("rw-------", PosixFilePermissions.toString(Files.getPosixFilePermissions(it)), it.toString()) }
            assertEquals("rwx------", PosixFilePermissions.toString(Files.getPosixFilePermissions(dir)))
        } else {
            val owner = Files.getOwner(dir)
            // keytool writes the key store with what the directory hands down: the owner alone
            assertEquals(
                listOf(owner),
                Files.getFileAttributeView(dir, AclFileAttributeView::class.java).acl
                    .filter { it.type() == AclEntryType.ALLOW }.map { it.principal() }.distinct(),
            )
            files.forEach { file ->
                val allowed = Files.getFileAttributeView(file, AclFileAttributeView::class.java).acl
                    .filter { it.type() == AclEntryType.ALLOW }.map { it.principal() }
                assertEquals(listOf(owner), allowed.distinct(), file.toString())
            }
        }
    }

    @Test
    fun theHostsAndValidityAreThoseGiven() = runBlocking {
        val dir = tmp.resolve("hosts")
        JvmPlatformServices.createSelfSignedStores(dir.toString(), "Passw0rdOfTheTest", listOf("solr1.example.com", "10.0.0.5"), 30)
        val certificate = load(dir.resolve("solr-ssl.keystore.p12"), "Passw0rdOfTheTest").getCertificate("solr-ssl") as X509Certificate
        assertEquals(setOf("solr1.example.com", "10.0.0.5"), certificate.subjectAlternativeNames.map { it[1].toString() }.toSet())
        val days = (certificate.notAfter.time - certificate.notBefore.time) / 86_400_000
        assertEquals(30, days)
    }

    @Test
    fun certificatesAreReadAndImported() = runBlocking {
        val ca = tmp.resolve("ca")
        JvmPlatformServices.createSelfSignedStores(ca.toString(), "Passw0rdOfTheTest", listOf("ca.example.com"))
        val keyStore = ca.resolve("solr-ssl.keystore.p12").toString()
        val read = JvmPlatformServices.certificates(keyStore, "PKCS12", "Passw0rdOfTheTest").single()
        assertEquals("solr-ssl", read.alias)
        assertEquals("CN=ca.example.com", read.subject)
        assertTrue(read.hasKey)

        val trustStore = tmp.resolve("trust.p12").toString()
        val subjects = JvmPlatformServices.importCertificates(trustStore, "PKCS12", "trustpw", ca.resolve("cert.pem").toString(), "my-ca")
        assertEquals(listOf("CN=ca.example.com"), subjects)
        val imported = JvmPlatformServices.certificates(trustStore, "PKCS12", "trustpw").single()
        assertEquals("my-ca", imported.alias)
        assertEquals(false, imported.hasKey)
        val again = runCatching { JvmPlatformServices.importCertificates(trustStore, "PKCS12", "trustpw", ca.resolve("cert.pem").toString(), "my-ca") }
        assertContains(again.exceptionOrNull()!!.message!!, "already has an entry my-ca")
    }
}
