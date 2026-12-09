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

import com.github.ajalt.clikt.core.CliktError
import java.io.ByteArrayOutputStream
import java.io.IOException
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.attribute.AclEntry
import java.nio.file.attribute.AclEntryFlag
import java.nio.file.attribute.AclEntryPermission
import java.nio.file.attribute.AclEntryType
import java.nio.file.attribute.AclFileAttributeView
import java.nio.file.attribute.PosixFilePermissions
import java.security.KeyStore
import java.security.cert.CertificateFactory
import java.security.cert.X509Certificate
import java.util.Base64
import java.util.concurrent.TimeUnit
import org.apache.solr.cli.auth.writeOwnerOnly
import org.apache.solr.cli.auth.writeOwnerOnlyBytes

private const val ALIAS = "solr-ssl"
private const val PASSWORD_VARIABLE = "SOLR_CLI_STORE_PASSWORD"
private const val KEYTOOL_TIMEOUT_MINUTES = 2L

/** An IPv4 address, or an IPv6 one, which has colons. */
private val IP_ADDRESS = Regex("""\d{1,3}(\.\d{1,3}){3}|.*:.*""")

/** The certificates of the store at [path]. */
internal fun readCertificates(path: Path, type: String, password: String?): List<CertificateInfo> {
    val store = KeyStore.getInstance(type)
    try {
        Files.newInputStream(path).use { store.load(it, password?.toCharArray()) }
    } catch (e: IOException) {
        throw CliktError("Cannot read the store $path: ${e.message}")
    }
    return store.aliases().toList().sorted().mapNotNull { alias ->
        val certificate = store.getCertificate(alias) as? X509Certificate ?: return@mapNotNull null
        CertificateInfo(
            alias = alias,
            subject = certificate.subjectX500Principal.name,
            issuer = certificate.issuerX500Principal.name,
            notAfterMillis = certificate.notAfter.time,
            hasKey = store.isKeyEntry(alias),
        )
    }
}

/** Adds the certificates of [pemFile] to the store at [path], creating it if it does not exist. */
internal fun importCertificates(path: Path, type: String, password: String, pemFile: Path, alias: String): List<String> {
    val certificates = Files.newInputStream(pemFile).use { CertificateFactory.getInstance("X.509").generateCertificates(it) }
        .filterIsInstance<X509Certificate>()
    if (certificates.isEmpty()) throw CliktError("$pemFile has no certificate.")
    val store = KeyStore.getInstance(type)
    if (Files.exists(path)) Files.newInputStream(path).use { store.load(it, password.toCharArray()) } else store.load(null, null)
    certificates.forEachIndexed { index, certificate ->
        val name = if (certificates.size == 1) alias else "$alias-${index + 1}"
        if (store.containsAlias(name)) throw CliktError("The store $path already has an entry $name; choose another --alias.")
        store.setCertificateEntry(name, certificate)
    }
    val bytes = ByteArrayOutputStream().also { store.store(it, password.toCharArray()) }.toByteArray()
    writeOwnerOnlyBytes(path.toString(), bytes)
    return certificates.map { it.subjectX500Principal.name }
}

/**
 * The key store of [PlatformServices.createSelfSignedStores], made by the JDK's keytool, as the JDK
 * has no public API to sign a certificate; the password reaches keytool in its environment.
 */
internal fun createSelfSignedStores(
    dir: Path,
    password: String,
    hosts: List<String> = listOf("localhost", "127.0.0.1"),
    validityDays: Int = 365,
): String {
    require(hosts.isNotEmpty()) { "The certificate needs at least one host" }
    val san = hosts.joinToString(",") { if (IP_ADDRESS.matches(it)) "IP:$it" else "DNS:$it" }
    Files.createDirectories(dir)
    restrictToOwner(dir)
    val keyStore = dir.resolve("solr-ssl.keystore.p12")
    val keytool = Path.of(System.getProperty("java.home"), "bin", "keytool").toString()
    val process = ProcessBuilder(
        keytool, "-genkeypair", "-alias", ALIAS, "-keyalg", "RSA", "-keysize", "2048", "-validity", validityDays.toString(),
        "-dname", "CN=${hosts.first()}", "-ext", "SAN=$san", "-storetype", "PKCS12",
        "-keystore", keyStore.toString(), "-storepass:env", PASSWORD_VARIABLE, "-keypass:env", PASSWORD_VARIABLE,
    ).redirectErrorStream(true).apply { environment()[PASSWORD_VARIABLE] = password }.start()
    process.outputStream.close()
    val output = process.inputStream.bufferedReader().use { it.readText() }
    if (!process.waitFor(KEYTOOL_TIMEOUT_MINUTES, TimeUnit.MINUTES) || process.exitValue() != 0) {
        process.destroyForcibly()
        throw CliktError("keytool could not create $keyStore: ${output.trim()}")
    }
    // keytool leaves the file to the default permissions
    writeOwnerOnlyBytes(keyStore.toString(), Files.readAllBytes(keyStore))

    val store = KeyStore.getInstance("PKCS12")
    Files.newInputStream(keyStore).use { store.load(it, password.toCharArray()) }
    val certificate = store.getCertificate(ALIAS) as X509Certificate
    val trustStore = KeyStore.getInstance("PKCS12").apply {
        load(null, null)
        setCertificateEntry(ALIAS, certificate)
    }
    val trustBytes = ByteArrayOutputStream().also { trustStore.store(it, password.toCharArray()) }.toByteArray()
    writeOwnerOnlyBytes(dir.resolve("solr-ssl.truststore.p12").toString(), trustBytes)
    val pem = "-----BEGIN CERTIFICATE-----\n" +
        Base64.getMimeEncoder(64, "\n".toByteArray()).encodeToString(certificate.encoded) +
        "\n-----END CERTIFICATE-----\n"
    writeOwnerOnly(dir.resolve("cert.pem").toString(), pem)
    return "subject=${certificate.subjectX500Principal.name}\nnotBefore=${certificate.notBefore}\nnotAfter=${certificate.notAfter}"
}

/**
 * Lets only the owner into [dir] before anything secret is written there: what keytool creates in
 * it starts out with the directory's permissions, or on Windows its inheritable ACL.
 */
private fun restrictToOwner(dir: Path) {
    val views = dir.fileSystem.supportedFileAttributeViews()
    when {
        "posix" in views -> Files.setPosixFilePermissions(dir, PosixFilePermissions.fromString("rwx------"))
        "acl" in views -> {
            val me = dir.fileSystem.userPrincipalLookupService.lookupPrincipalByName(System.getProperty("user.name"))
            Files.getFileAttributeView(dir, AclFileAttributeView::class.java).acl = listOf(
                AclEntry.newBuilder()
                    .setType(AclEntryType.ALLOW)
                    .setPrincipal(me)
                    .setPermissions(AclEntryPermission.entries.toSet())
                    .setFlags(AclEntryFlag.FILE_INHERIT, AclEntryFlag.DIRECTORY_INHERIT)
                    .build(),
            )
        }
        else -> throw CliktError("Cannot restrict $dir to its owner on this file system; not creating keys in it.")
    }
}
