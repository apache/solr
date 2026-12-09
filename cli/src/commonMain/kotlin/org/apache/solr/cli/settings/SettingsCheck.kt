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

package org.apache.solr.cli.settings

/** One finding of [checkSettings]: an [error] makes the settings unusable, a warning likely a mistake. */
data class SettingsFinding(val error: Boolean, val message: String)

/** Settings naming a file or directory that must exist when set. */
private val PATH_KEYS = with(SettingKeys) {
    listOf(
        INSTALL_DIR, SERVER_DIR, DEFAULT_CONFDIR, JAVA_HOME, LOG4J_PROPS, AUTH_CLIENT_CONFIG,
        SSL_KEY_STORE, SSL_TRUST_STORE, SSL_CLIENT_KEY_STORE, SSL_CLIENT_TRUST_STORE,
    )
}

private val PORT_KEYS = with(SettingKeys) { listOf(PORT, SSL_PORT, STOP_PORT, ADVERTISE_PORT, JMX_RMI_PORT) }

/** Environment variables that start like a setting's but are none, though bin/solr or the nodes read them. */
private val OTHER_SOLR_ENV = setOf("SOLR_INCLUDE")

/**
 * Checks [settings] for values that would make a command fail or likely do something unintended:
 * values that do not parse, ports out of range, files that do not exist ([exists]), HTTPS without
 * a key store, config file keys that are ignored ([ignoredConfigKeys]), and config file keys and
 * environment variables ([env]) that are spelled almost like a setting.
 */
fun checkSettings(
    settings: Settings,
    env: Map<String, String>,
    ignoredConfigKeys: List<String>,
    exists: (String) -> Boolean,
): List<SettingsFinding> = buildList {
    fun error(message: String) = add(SettingsFinding(true, message))
    fun warning(message: String) = add(SettingsFinding(false, message))
    val known = SettingKeys.all.map { it.key }

    SettingKeys.all.forEach { key ->
        val value = settings.valueOf(key)?.takeIf { it.origin != DEFAULT_ORIGIN } ?: return@forEach
        val parsed = try {
            key.parse(value.raw)
        } catch (e: IllegalArgumentException) {
            error("${key.key} (${value.origin}): ${e.message}")
            return@forEach
        }
        if (key in PORT_KEYS && (parsed as Int) !in 1..65535) error("${key.key} (${value.origin}): $parsed is no port; use 1 to 65535.")
        if (key in PATH_KEYS && !exists(parsed as String)) error("${key.key} (${value.origin}): $parsed does not exist.")
    }
    if (runCatching { settings[SettingKeys.SSL_ENABLED] }.getOrDefault(false) && settings.getOrNull(SettingKeys.SSL_KEY_STORE) == null) {
        error("${SettingKeys.SSL_ENABLED.key} is true, but ${SettingKeys.SSL_KEY_STORE.key} names no key store.")
    }
    ignoredConfigKeys.forEach { error("$it ($CONFIG_FILE_ORIGIN): no setting, and it does not start with 'solr.', so nothing reads it.") }
    settings.nodePropertyValues().forEach { (key, value) ->
        closest(key.toKebabCase(), known)?.let { warning("$key (${value.origin}): passed to the nodes as a system property; did you mean $it?") }
    }
    val envNames = SettingKeys.all.map { it.envName }
    env.keys.filter { it.startsWith("SOLR_") && it !in envNames && it !in OTHER_SOLR_ENV }.sorted().forEach { name ->
        closest(name, envNames)?.let { warning("$name (env): no setting; did you mean $it?") }
    }
}

/** The one candidate within two edits of [word], if there is exactly one. */
private fun closest(word: String, candidates: List<String>): String? =
    candidates.filter { it != word && editDistance(word, it) <= 2 }.singleOrNull()

private fun String.toKebabCase(): String = buildString {
    this@toKebabCase.forEachIndexed { index, c ->
        if (c.isUpperCase() && index > 0 && !this@toKebabCase[index - 1].isUpperCase()) append('-')
        append(c.lowercaseChar())
    }
}

/** The Levenshtein distance of [a] and [b]. */
internal fun editDistance(a: String, b: String): Int {
    var previous = IntArray(b.length + 1) { it }
    for (i in 1..a.length) {
        val current = IntArray(b.length + 1)
        current[0] = i
        for (j in 1..b.length) {
            val cost = if (a[i - 1] == b[j - 1]) 0 else 1
            current[j] = minOf(previous[j] + 1, current[j - 1] + 1, previous[j - 1] + cost)
        }
        previous = current
    }
    return previous[b.length]
}
