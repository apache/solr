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
import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonObject

/** The version that follows the newest installed one: `latest` on the command line. */
internal const val LATEST = "latest"

/** What a collection's `PKG_VERSIONS` holds for a package pegged to the newest installed version. */
internal const val PEGGED_TO_LATEST = "\$LATEST"

/** A package repository, as `/repositories.json` in ZooKeeper lists it. */
@Serializable
internal data class PackageRepository(val name: String, val url: String)

/** A package as a repository's `repository.json` describes it. */
@Serializable
internal data class RepositoryPackage(
    val name: String,
    val description: String? = null,
    val versions: List<PackageRelease> = emptyList(),
)

@Serializable
internal data class PackageRelease(
    val version: String,
    val date: String? = null,
    val artifacts: List<PackageArtifact> = emptyList(),
    /** Kept as written, unknown fields included; read through [PackageManifest]. */
    val manifest: JsonObject? = null,
)

@Serializable
internal data class PackageArtifact(val url: String, val sig: String? = null)

@Serializable
internal data class PackageManifest(
    @SerialName("version-constraint") val versionConstraint: String? = null,
    val plugins: List<PackagePlugin> = emptyList(),
    @SerialName("parameter-defaults") val parameterDefaults: Map<String, String> = emptyMap(),
)

@Serializable
internal data class PackagePlugin(
    val name: String,
    val type: String = "collection",
    @SerialName("setup-command") val setupCommand: PluginCommand? = null,
    @SerialName("uninstall-command") val uninstallCommand: PluginCommand? = null,
    @SerialName("verify-command") val verifyCommand: PluginCommand? = null,
) {
    val isCluster get() = type.equals("cluster", ignoreCase = true)
    val isCollection get() = type.equals("collection", ignoreCase = true)
}

/** A request a plugin's manifest asks for: [path] is below the Solr node, such as `/api/...`. */
@Serializable
internal data class PluginCommand(
    val path: String? = null,
    val method: String? = null,
    val payload: JsonElement? = null,
    val condition: String? = null,
    val expected: String? = null,
)

/** A package version installed in the cluster. */
internal data class InstalledPackage(
    val name: String,
    val version: String,
    val manifest: PackageManifest,
    val files: List<String>,
) {
    override fun toString() = "$name:$version"
}

/** `name` or `name:version`. */
internal fun parsePackageVersion(text: String): Pair<String, String?> {
    val parts = text.split(':')
    if (parts.size > 2 || parts.any { !SAFE_NAME.matches(it) }) {
        throw CliktError("Invalid package name and version: $text; use <name> or <name>:<version>.")
    }
    return parts[0] to parts.getOrNull(1)
}

/**
 * [text] with each `${param}` replaced: parameter defaults, or their [overrides], then the other
 * [overrides], then the [system] parameters (collection, package-name, ...).
 */
internal fun resolvePlaceholders(
    text: String,
    defaults: Map<String, String>,
    overrides: Map<String, String>,
    system: Map<String, String>,
): String {
    var result = text
    defaults.forEach { (name, value) -> result = result.replace("\${$name}", overrides[name] ?: value) }
    overrides.forEach { (name, value) -> result = result.replace("\${$name}", value) }
    system.forEach { (name, value) -> result = result.replace("\${$name}", value) }
    return result
}

private val SAFE_NAME = Regex("""[A-Za-z0-9_][A-Za-z0-9._-]*""")

/** [name] if it is one plain file name, safe to use below a directory; an error otherwise. */
internal fun safeFileName(name: String): String {
    if (!SAFE_NAME.matches(name) || name == "." || name == "..") {
        throw CliktError("'$name' is not a plain file name (letters, digits, '.', '_' and '-', not starting with '.').")
    }
    return name
}

/** The SHA-512 digest of [data], in lower-case hex. */
internal expect fun sha512Hex(data: ByteArray): String

/** The entry [name] of the zip (jar) [zip]; `null` if it has none. */
internal expect fun zipEntry(zip: ByteArray, name: String): ByteArray?
