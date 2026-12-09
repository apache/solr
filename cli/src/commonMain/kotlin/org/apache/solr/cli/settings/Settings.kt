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

/** Thrown when a setting without default is read but no source defines it. */
class MissingSettingException(key: SettingKey<*>) :
    IllegalStateException("Setting ${key.key} is required: set it via its option, ${key.envName}, or the config file")

/** Prefix of the unknown config file keys that are passed to the node as system properties. */
internal const val NODE_PROPERTY_PREFIX = "solr."

/** Resolves settings from [sources], in order of precedence, falling back to the key's default. */
class Settings(private val sources: List<SettingsSource>) {

    fun <T> getOrNull(key: SettingKey<T>): T? {
        for (source in sources) {
            val raw = source.get(key.key) ?: continue
            return key.parse(raw)
        }
        return key.default
    }

    operator fun <T> get(key: SettingKey<T>): T = getOrNull(key) ?: throw MissingSettingException(key)

    /**
     * Entries of the sources that are not settings of the CLI and whose key starts with `solr.`,
     * by key as written: system properties for the node, such as `solr.autoSoftCommit.maxTime`.
     */
    fun nodeProperties(): Map<String, String> = buildMap {
        sources.asReversed().forEach { source -> putAll(source.unknownEntries().filterKeys { it.startsWith(NODE_PROPERTY_PREFIX) }) }
    }

    /** These settings, with [values] (canonical key to raw value) taking precedence over every source. */
    fun withOverrides(values: Map<String, String>): Settings = Settings(listOf(MapSource(values)) + sources)
}
