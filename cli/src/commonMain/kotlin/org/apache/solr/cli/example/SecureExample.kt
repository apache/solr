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

package org.apache.solr.cli.example

import kotlinx.io.files.Path
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonArray
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import org.apache.solr.cli.auth.hashPassword
import org.apache.solr.cli.auth.secureRandomBytes
import org.apache.solr.cli.auth.securityJson
import org.apache.solr.cli.auth.yamlString
import org.apache.solr.cli.settings.LIST_SEPARATOR
import org.apache.solr.cli.settings.SettingKeys

/**
 * The secure example: two HTTPS nodes with basic authentication and ZooKeeper digest ACLs, the
 * end state of the Securing Solr tutorial. One password serves the key and trust stores and every
 * demonstration account.
 */
internal object SecureExample {

    /** Accounts of the example and their roles. */
    val USER_ROLES = linkedMapOf(
        "admin" to listOf("superadmin", "admin"),
        "index" to listOf("index", "search"),
        "search" to listOf("search"),
    )

    const val KEY_STORE = "solr-ssl.keystore.p12"
    const val TRUST_STORE = "solr-ssl.truststore.p12"
    const val ZK_CREDENTIALS = "zk-credentials.properties"
    const val CLIENT_CONFIG = "basicAuth.conf"
    const val CONFIG = "solr.yaml"

    private const val PASSWORD_LENGTH = 20
    private const val ALPHABET = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789"

    /** A fresh password of letters and digits. */
    fun password(): String = buildString {
        // bytes at or above the largest multiple of the alphabet's size would favour its first letters
        val limit = 256 - 256 % ALPHABET.length
        while (length < PASSWORD_LENGTH) {
            secureRandomBytes(PASSWORD_LENGTH).map { it.toInt() and 0xff }.filter { it < limit }
                .take(PASSWORD_LENGTH - length)
                .forEach { append(ALPHABET[it % ALPHABET.length]) }
        }
    }

    /**
     * `security.json` that blocks unknown users and gives the admin, index and search accounts,
     * all with [password], their roles; search may also read the cluster's collections.
     */
    fun securityJson(password: String): String {
        val template = Json.parseToJsonElement(securityJson("admin", password, blockUnknown = true)).jsonObject
        val authentication = template.getValue("authentication").jsonObject
        val authorization = template.getValue("authorization").jsonObject
        val credentials = JsonObject(USER_ROLES.keys.associateWith { JsonPrimitive(hashPassword(password)) })
        val permissions = JsonArray(
            authorization.getValue("permissions").jsonArray.map { permission ->
                if (permission.jsonObject["name"]?.jsonPrimitive?.content == "collection-admin-read") {
                    JsonObject(permission.jsonObject + ("role" to buildJsonArray { add(JsonPrimitive("admin")); add(JsonPrimitive("search")) }))
                } else {
                    permission
                }
            },
        )
        val userRoles = JsonObject(USER_ROLES.mapValues { (_, roles) -> JsonArray(roles.map(::JsonPrimitive)) })
        val result = buildJsonObject {
            put("authentication", JsonObject(authentication + ("credentials" to credentials)))
            put("authorization", JsonObject(authorization + ("permissions" to permissions) + ("user-role" to userRoles)))
        }
        return prettyJson.encodeToString(JsonObject.serializer(), result)
    }

    /** The settings of the example's nodes and of the CLI talking to them, by key; lists joined by [LIST_SEPARATOR]. */
    fun settings(home: Path, password: String): Map<String, String> {
        val tls = Path(home, "tls")
        return linkedMapOf(
            SettingKeys.SSL_ENABLED.key to "true",
            SettingKeys.SSL_KEY_STORE.key to Path(tls, KEY_STORE).toString(),
            SettingKeys.SSL_KEY_STORE_TYPE.key to "PKCS12",
            SettingKeys.SSL_KEY_STORE_PASSWORD.key to password,
            SettingKeys.SSL_TRUST_STORE.key to Path(tls, TRUST_STORE).toString(),
            SettingKeys.SSL_TRUST_STORE_TYPE.key to "PKCS12",
            SettingKeys.SSL_TRUST_STORE_PASSWORD.key to password,
            SettingKeys.SSL_CLIENT_NEED_AUTH_ENABLED.key to "false",
            SettingKeys.SSL_CLIENT_WANT_AUTH_ENABLED.key to "false",
            SettingKeys.SSL_CHECK_PEER_NAME_ENABLED.key to "true",
            SettingKeys.BIND_HOST.key to LOOPBACK,
            SettingKeys.ADVERTISE_HOST.key to LOOPBACK,
            SettingKeys.PID_DIR.key to home.toString(),
            SettingKeys.ULIMIT_CHECKS_ENABLED.key to "false",
            SettingKeys.AUTH_TYPE.key to "basic",
            SettingKeys.AUTH_CLIENT_CONFIG.key to Path(tls, CLIENT_CONFIG).toString(),
            // a list of one item still needs the separator, or a path with spaces is split
            // the nodes' directories, and not tls, which holds the keys and passwords
            SettingKeys.OPTS.key to "-Dsolr.security.allow.paths=${Path(home, "node1")},${Path(home, "node2")}" + LIST_SEPARATOR,
            SettingKeys.ZK_CREDS_AND_ACLS.key to listOf(
                "-DzkCredentialsInjector=org.apache.solr.common.cloud.VMParamsZkCredentialsInjector",
                "-DzkCredentialsProvider=org.apache.solr.common.cloud.DigestZkCredentialsProvider",
                "-DzkACLProvider=org.apache.solr.common.cloud.DigestZkACLProvider",
                "-DzkDigestCredentialsFile=${Path(tls, ZK_CREDENTIALS)}",
            ).joinToString(LIST_SEPARATOR),
        )
    }

    /** The YAML config file with [settings], for `--config` or `SOLR_CONFIG`. */
    fun config(settings: Map<String, String>): String = buildString {
        append("# The secure example, written by 'solr start example secure'. It holds the example's password:\n")
        append("# keep it readable by its owner only.\n")
        settings.forEach { (key, value) ->
            if (key in LIST_KEYS) {
                append(key).append(":\n")
                value.split(LIST_SEPARATOR).filter { it.isNotEmpty() }.forEach { append("  - ").append(yamlString(it)).append("\n") }
            } else {
                append(key).append(": ").append(yamlString(value)).append("\n")
            }
        }
    }

    /** ZooKeeper digest accounts: zk-admin may do anything, zk-readonly only read. */
    fun zkCredentials(password: String) =
        "zkDigestUsername=zk-admin\nzkDigestPassword=$password\nzkDigestReadonlyUsername=zk-readonly\nzkDigestReadonlyPassword=$password\n"

    /** The client config of the CLI and the nodes: the admin account. */
    fun clientConfig(password: String) = "httpBasicAuthUser=admin\nhttpBasicAuthPassword=$password\n"

    private const val LOOPBACK = "127.0.0.1"
    private val LIST_KEYS = setOf(SettingKeys.OPTS.key, SettingKeys.ZK_CREDS_AND_ACLS.key)
    private val prettyJson = Json { prettyPrint = true }
}
