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

/**
 * Returns the environment variable that belongs to the canonical setting [key].
 *
 * The name is derived mechanically: `solr.ssl.key-store` becomes `SOLR_SSL_KEY_STORE`.
 */
fun envNameOf(key: String): String {
    require(key.startsWith("solr.")) { "Setting key '$key' must start with 'solr.'" }
    return key.uppercase().replace('.', '_').replace('-', '_')
}

/**
 * Definition of a single setting: its canonical [key] (lower-case, dot separated, kebab-case words),
 * the optional [default] and how a raw string value is parsed.
 *
 * Settings resolve in the order flag, environment variable, config file, default (see [Settings]).
 */
class SettingKey<T> private constructor(
    val key: String,
    val default: T?,
    /** What kind of value the setting takes. */
    val type: SettingType,
    // a list's separators may be whitespace that trimming would lose; its parser drops blank items
    private val trimmed: Boolean = true,
    private val parser: (String) -> T,
) {

    /** Whether the setting switches something on or off. */
    val isBoolean: Boolean get() = type == SettingType.BOOLEAN

    /** Whether the value is a list of items. */
    val isList: Boolean get() = type == SettingType.LIST

    /** Environment variable that carries this setting. */
    val envName: String = envNameOf(key)

    /** Parses [raw], naming the key and environment variable if the value is invalid. */
    fun parse(raw: String): T = try {
        parser(if (trimmed) raw.trim() else raw)
    } catch (e: IllegalArgumentException) {
        throw IllegalArgumentException(
            "Invalid value '$raw' for setting $key (environment variable $envName)",
            e,
        )
    }

    override fun toString(): String = key

    companion object {
        fun string(key: String, default: String? = null) =
            SettingKey(key, default, SettingType.STRING) { it }

        fun int(key: String, default: Int? = null) =
            SettingKey(key, default, SettingType.INTEGER) { it.toInt() }

        fun long(key: String, default: Long? = null) =
            SettingKey(key, default, SettingType.INTEGER) { it.toLong() }

        fun boolean(key: String, default: Boolean? = null) =
            SettingKey(key, default, SettingType.BOOLEAN) {
                when (it.lowercase()) {
                    "true" -> true
                    "false" -> false
                    else -> throw IllegalArgumentException("Expected true or false")
                }
            }

        /** A whitespace separated list; a list of the config file keeps its items, spaces and all. */
        fun list(key: String, default: List<String>? = null) = SettingKey(key, default, SettingType.LIST, trimmed = false, parser = ::listItems)
    }
}

/** The kinds of setting values. */
enum class SettingType { STRING, INTEGER, BOOLEAN, LIST }

/** What separates the items of a config file list in its raw value. */
internal const val LIST_SEPARATOR = "\n"

/** The items of a raw list value: its lines if it has several, else its whitespace separated words. */
internal fun listItems(raw: String): List<String> =
    (if (LIST_SEPARATOR in raw) raw.split(LIST_SEPARATOR) else raw.split(Regex("""\s+"""))).filter { it.isNotBlank() }
