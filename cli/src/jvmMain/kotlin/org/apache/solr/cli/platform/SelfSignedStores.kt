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
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.attribute.AclEntry
import java.nio.file.attribute.AclEntryFlag
import java.nio.file.attribute.AclEntryPermission
import java.nio.file.attribute.AclEntryType
import java.nio.file.attribute.AclFileAttributeView
import java.nio.file.attribute.PosixFilePermissions
import java.security.KeyStore
import java.security.cert.X509Certificate
import java.util.Base64
import java.util.concurrent.TimeUnit
import org.apache.solr.cli.auth.writeOwnerOnly
import org.apache.solr.cli.auth.writeOwnerOnlyBytes

private const val ALIAS = "solr-ssl"
private const val PASSWORD_VARIABLE = "SOLR_CLI_STORE_PASSWORD"
private const val KEYTOOL_TIMEOUT_MINUTES = 2L

/**
 * The key store of [PlatformServices.createSelfSignedStores], made by the JDK's keytool, as the JDK
 * has no public API to sign a certificate; the password reaches keytool in its environment.
 */
internal fun createSelfSignedStores(dir: Path, password: String): String {
    Files.createDirectories(dir)
    restrictToOwner(dir)
    val keyStore = dir.resolve("solr-ssl.keystore.p12")
    val keytool = Path.of(System.getProperty("java.home"), "bin", "keytool").toString()
    val process = ProcessBuilder(
        keytool, "-genkeypair", "-alias", ALIAS, "-keyalg", "RSA", "-keysize", "2048", "-validity", "365",
        "-dname", "CN=localhost", "-ext", "SAN=DNS:localhost,IP:127.0.0.1", "-storetype", "PKCS12",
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
