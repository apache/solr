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

package org.apache.solr.cli.packages

import com.github.ajalt.clikt.core.CliktError
import java.security.MessageDigest
import java.util.HexFormat
import java.util.zip.ZipInputStream

/** The largest zip entry [zipEntry] reads. */
private const val MAX_ENTRY_BYTES = 1 shl 20

internal actual fun sha512Hex(data: ByteArray): String = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-512").digest(data))

internal actual fun zipEntry(zip: ByteArray, name: String): ByteArray? = ZipInputStream(zip.inputStream()).use { input ->
    generateSequence { input.nextEntry }.firstOrNull { it.name == name }?.let {
        val bytes = input.readNBytes(MAX_ENTRY_BYTES + 1)
        if (bytes.size > MAX_ENTRY_BYTES) throw CliktError("$name in the package is larger than $MAX_ENTRY_BYTES bytes")
        bytes
    }
}
