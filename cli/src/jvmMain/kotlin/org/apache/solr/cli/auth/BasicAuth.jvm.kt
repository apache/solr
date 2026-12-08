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

package org.apache.solr.cli.auth

import com.github.ajalt.clikt.core.CliktError
import java.nio.ByteBuffer
import java.nio.file.Files
import java.nio.file.LinkOption
import java.nio.file.Path
import java.nio.file.StandardOpenOption
import java.nio.file.attribute.AclEntry
import java.nio.file.attribute.AclEntryPermission
import java.nio.file.attribute.AclEntryType
import java.nio.file.attribute.AclFileAttributeView
import java.nio.file.attribute.FileAttribute
import java.nio.file.attribute.PosixFilePermissions
import java.security.MessageDigest
import java.security.SecureRandom

internal actual fun sha256(data: ByteArray): ByteArray = MessageDigest.getInstance("SHA-256").digest(data)

private val random = SecureRandom()

internal actual fun secureRandomBytes(size: Int): ByteArray = ByteArray(size).also(random::nextBytes)

internal actual fun writeOwnerOnly(path: String, text: String) = writeOwnerOnlyBytes(path, text.encodeToByteArray())

/** [writeOwnerOnly] for binary content, such as a key store. */
internal fun writeOwnerOnlyBytes(path: String, bytes: ByteArray) {
    val file = Path.of(path)
    if (Files.isSymbolicLink(file)) throw CliktError("$path is a symbolic link; not writing credentials through it.")
    // a link is not followed by delete, and CREATE_NEW fails on anything put there meanwhile
    Files.deleteIfExists(file)
    val views = file.fileSystem.supportedFileAttributeViews()
    when {
        "posix" in views -> Files.newByteChannel(
            file,
            setOf(StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE),
            PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")),
        ).use { it.write(ByteBuffer.wrap(bytes)) }
        "acl" in views -> {
            val me = file.fileSystem.userPrincipalLookupService.lookupPrincipalByName(System.getProperty("user.name"))
            val ownerOnly = AclEntry.newBuilder()
                .setType(AclEntryType.ALLOW)
                .setPrincipal(me)
                .setPermissions(AclEntryPermission.entries.toSet())
                .build()
            val attribute = object : FileAttribute<List<AclEntry>> {
                override fun name() = "acl:acl"
                override fun value() = listOf(ownerOnly)
            }
            val written = Files.newByteChannel(file, setOf(StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE), attribute).use { channel ->
                // inherited entries would let others in: check what the file got before the password goes in
                val acl = Files.getFileAttributeView(file, AclFileAttributeView::class.java, LinkOption.NOFOLLOW_LINKS).acl
                acl.none { it.type() == AclEntryType.ALLOW && it.principal() != me } &&
                    channel.write(ByteBuffer.wrap(bytes)) >= 0
            }
            if (!written) {
                Files.deleteIfExists(file)
                throw CliktError("Cannot restrict $path to its owner; not writing credentials into it.")
            }
        }
        else -> throw CliktError("Cannot restrict $path to its owner on this file system; not writing credentials into it.")
    }
}
