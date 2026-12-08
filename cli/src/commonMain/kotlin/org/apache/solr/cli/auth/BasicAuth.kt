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

import kotlin.io.encoding.Base64
import kotlinx.io.buffered
import kotlinx.io.files.Path
import kotlinx.io.files.SystemFileSystem
import kotlinx.io.readString
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.jsonObject
import org.apache.solr.cli.settings.SettingKeys
import org.apache.solr.cli.settings.Settings
import org.apache.solr.cli.settings.YamlSource
import org.apache.solr.cli.utils.SolrJson

/** The node option naming the file with the credentials Solr's own HTTP clients send. */
private val HTTP_CLIENT_CONFIG = Regex("""-Dsolr\.httpclient\.config=(\S+)""")

/**
 * The credentials the CLI sends, as `user:password`: `solr.credentials`, else those of the file
 * `solr.auth.client-config` names, which `auth enable` writes and the nodes read as well, else
 * those of the file `-Dsolr.httpclient.config` names in `solr.auth.options`.
 */
fun Settings.clientCredentials(): String? =
    getOrNull(SettingKeys.CREDENTIALS)
        ?: getOrNull(SettingKeys.AUTH_CLIENT_CONFIG)?.let { clientConfigCredentials(Path(it)) }
        ?: getOrNull(SettingKeys.AUTH_OPTIONS)?.let(::httpClientConfigCredentials)

/** `user:password` from the properties file [authOptions] names; `null` without file or credentials. */
internal fun httpClientConfigCredentials(authOptions: String): String? =
    HTTP_CLIENT_CONFIG.find(authOptions)?.groupValues?.get(1)?.let { clientConfigCredentials(Path(it)) }

/** `user:password` from the properties [file]; `null` without file or credentials. */
private fun clientConfigCredentials(file: Path): String? {
    if (!SystemFileSystem.exists(file)) return null
    val properties = SystemFileSystem.source(file).buffered().use { it.readString() }.lines()
        .map { it.trimStart() }
        .filter { it.isNotEmpty() && !it.startsWith("#") && !it.startsWith("!") && '=' in it }
        .associate { it.substringBefore('=').trim() to it.substringAfter('=').trimStart() }
    val user = properties["httpBasicAuthUser"] ?: return null
    val password = properties["httpBasicAuthPassword"] ?: return null
    return "$user:$password"
}

/** Roles the user `auth enable` creates gets. */
internal val ALL_ROLES = listOf("superadmin", "admin", "search", "index")

/** Settings `auth enable` and `auth disable` manage in the config file. */
internal val AUTH_CONFIG_KEYS = listOf("solr.auth.type", "solr.auth.client-config", "solr.auth.options", "solr.auth.client.builder", "solr.credentials")

/** Users of the security.json template, which `auth enable` creates without a password. */
internal val TEMPLATE_USERS = linkedMapOf("admin" to "admin, index, search", "index" to "index, search", "search" to "search")

/** Base64 of SHA-256 applied twice to [password] after the salt, as Solr's `Sha256AuthenticationProvider` does. */
internal fun saltedSha256(password: String, saltBase64: String): String {
    val once = sha256(Base64.decode(saltBase64) + password.encodeToByteArray())
    return Base64.encode(sha256(once))
}

/** A credential as `security.json` stores it: `<hash> <salt>`, with a fresh 32-byte salt. */
internal fun hashPassword(password: String): String {
    val salt = Base64.encode(secureRandomBytes(32))
    return "${saltedSha256(password, salt)} $salt"
}

/**
 * `security.json` for basic authentication: Solr's template, with [user] holding every role and
 * [blockUnknown] set when given.
 */
internal fun securityJson(user: String, password: String, blockUnknown: Boolean?): String {
    val template = SolrJson.parseToJsonElement(SECURITY_JSON_TEMPLATE).jsonObject
    val authentication = template["authentication"]!!.jsonObject
    val authorization = template["authorization"]!!.jsonObject
    val credentials = authentication["credentials"]!!.jsonObject + (user to JsonPrimitive(hashPassword(password)))
    val userRoles = authorization["user-role"]!!.jsonObject + (user to JsonArray(ALL_ROLES.map(::JsonPrimitive)))
    val updatedAuthentication = authentication + ("credentials" to JsonObject(credentials)) +
        (blockUnknown?.let { mapOf("blockUnknown" to JsonPrimitive(it)) } ?: emptyMap())
    val result = JsonObject(
        template + ("authentication" to JsonObject(updatedAuthentication)) + ("authorization" to JsonObject(authorization + ("user-role" to JsonObject(userRoles)))),
    )
    return prettyJson.encodeToString(JsonObject.serializer(), result)
}

private val prettyJson = Json { prettyPrint = true }

private val TOP_LEVEL_KEY = Regex("""^([A-Za-z0-9._-]+)\s*:""")

private fun commentOutAuthSettings(lines: List<String>): List<String> = lines.map { line ->
    val key = TOP_LEVEL_KEY.find(line)?.groupValues?.get(1)
    if (key in AUTH_CONFIG_KEYS) "# $line" else line
}

/**
 * The YAML config [text] with its top-level auth settings commented out and [values] appended,
 * as `solr.in.sh` was edited before.
 */
internal fun enableAuthInConfig(text: String, values: Map<String, String>): String {
    val kept = commentOutAuthSettings(text.split("\n")).joinToString("\n")
    return buildString {
        append(kept)
        if (kept.isNotEmpty() && !kept.endsWith("\n")) append("\n")
        append("\n# The following lines were added by 'solr auth enable'\n")
        values.forEach { (key, value) -> append(key).append(": ").append(yamlString(value)).append("\n") }
    }
}

/** The YAML config [text] with its top-level auth settings commented out; `null` if it has none. */
internal fun disableAuthInConfig(text: String): String? {
    val lines = text.split("\n")
    val updated = commentOutAuthSettings(lines)
    return if (updated == lines) null else updated.joinToString("\n")
}

/**
 * Auth settings of the YAML config [text] that [enableAuthInConfig] and [disableAuthInConfig]
 * cannot comment out, as they are not top-level dotted keys (`solr:` / `  credentials: ...`).
 */
internal fun unrewritableAuthSettings(text: String): List<String> {
    val rest = YamlSource(commentOutAuthSettings(text.split("\n")).joinToString("\n"))
    return AUTH_CONFIG_KEYS.filter { rest.get(it) != null }
}

internal fun yamlString(value: String): String = "\"" + value.replace("\\", "\\\\").replace("\"", "\\\"") + "\""

/** SHA-256 of [data]. */
internal expect fun sha256(data: ByteArray): ByteArray

/**
 * Writes [text] to a new file at [path] that only its owner can read and write, replacing a
 * regular file there; refuses a symbolic link, and a file system that cannot restrict access.
 */
internal expect fun writeOwnerOnly(path: String, text: String)

/** [size] bytes from a cryptographically strong random source. */
internal expect fun secureRandomBytes(size: Int): ByteArray

/** Solr's `security.json` template for basic authentication (`solr-core`'s `security.json` resource). */
private const val SECURITY_JSON_TEMPLATE = """
{
  "authentication": {
    "blockUnknown": false,
    "class": "solr.BasicAuthPlugin",
    "credentials": {"search": "", "index": "", "admin": ""}
  },
  "authorization": {
    "class": "solr.RuleBasedAuthorizationPlugin",
    "permissions": [
      {"name": "security-edit", "role": "superadmin"},
      {"name": "security-read", "role": "admin"},
      {"name": "config-edit", "role": "admin"},
      {"name": "config-read", "role": "admin"},
      {"name": "collection-admin-edit", "role": "admin"},
      {"name": "core-admin-edit", "role": "admin"},
      {"name": "core-admin-read", "role": "admin"},
      {"name": "read", "role": "search"},
      {"name": "collection-admin-read", "role": "search"},
      {"name": "update", "role": "index"},
      {"name": "health", "role": null},
      {"name": "metrics-read", "role": null},
      {"name": "all", "role": "admin"}
    ],
    "user-role": {
      "search": ["search"],
      "index": ["index", "search"],
      "admin": ["admin", "index", "search"]
    }
  }
}
"""
