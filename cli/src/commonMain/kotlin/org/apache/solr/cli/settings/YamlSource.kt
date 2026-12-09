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

import com.charleskorn.kaml.EmptyYamlDocumentException
import com.charleskorn.kaml.Yaml
import com.charleskorn.kaml.YamlList
import com.charleskorn.kaml.YamlMap
import com.charleskorn.kaml.YamlNode
import com.charleskorn.kaml.YamlNull
import com.charleskorn.kaml.YamlScalar

/**
 * Settings from a YAML config file. Nested maps are flattened to dotted keys, camelCase keys are
 * normalized to kebab-case and lists become whitespace separated values.
 *
 * Keys that are no setting of the CLI ([knownKeys]) are kept as written, for [unknownEntries].
 *
 * The map `profiles` holds named sets of entries; those of [profile] take precedence over the
 * entries at the top level, such as the ZooKeeper and credentials of one cluster.
 */
class YamlSource(
    text: String,
    private val knownKeys: Set<String> = SettingKeys.all.map { it.key }.toSet(),
    /** The profile whose entries win over the top-level ones; it must exist. */
    private val profile: String? = null,
) : SettingsSource {

    /** Values by normalized key, and by key as written. */
    private val entries: List<Entry> = try {
        buildList { flatten("", "", Yaml.default.parseToYamlNode(text)) }
    } catch (_: EmptyYamlDocumentException) {
        // blank, or only comments
        emptyList()
    }

    /** The profiles of the file by name, with their entries; the profile's name dropped from each key. */
    private val profiles: Map<String, List<Entry>> = entries.filter { it.written.startsWith(PROFILES_PREFIX) }
        .groupBy({ it.written.removePrefix(PROFILES_PREFIX).substringBefore('.') }) {
            Entry(it.key.removePrefix(PROFILES_PREFIX).substringAfter('.'), it.written.removePrefix(PROFILES_PREFIX).substringAfter('.'), it.value, it.list)
        }

    /** Names of the profiles of the file. */
    val profileNames: Set<String> get() = profiles.keys

    private val topLevel = entries.filterNot { it.written.startsWith(PROFILES_PREFIX) }

    private val profileEntries: List<Entry> = profile?.let {
        profiles[it] ?: throw IllegalArgumentException(
            "The config file has no profile '$it'" + (if (profiles.isEmpty()) "." else "; its profiles are ${profiles.keys.sorted().joinToString()}."),
        )
    }.orEmpty()

    private val profileValues: Map<String, String> = profileEntries.associate { it.key to it.value }

    private val values: Map<String, String> = topLevel.associate { it.key to it.value }

    override fun get(key: String): String? = profileValues[key] ?: values[key]

    override fun origin(key: String) = if (key in profileValues) "$CONFIG_FILE_ORIGIN, profile $profile" else CONFIG_FILE_ORIGIN

    /** List items are joined with commas, the separator of Solr's list properties. */
    override fun unknownEntries(): Map<String, String> = (topLevel + profileEntries).filter { it.key !in knownKeys }
        .associate { it.written to if (it.list) it.value.split(LIST_SEPARATOR).filter(String::isNotEmpty).joinToString(",") else it.value }

    private class Entry(val key: String, val written: String, val value: String, val list: Boolean = false)

    private companion object {
        const val PROFILES_PREFIX = "profiles."
    }

    private fun MutableList<Entry>.flatten(prefix: String, writtenPrefix: String, node: YamlNode) {
        when (node) {
            is YamlMap -> node.entries.forEach { (name, child) ->
                val part = name.content.toKebabCase()
                flatten(
                    if (prefix.isEmpty()) part else "$prefix.$part",
                    if (writtenPrefix.isEmpty()) name.content else "$writtenPrefix.${name.content}",
                    child,
                )
            }
            // ends with the separator, so one item with spaces stays one item
            is YamlList -> add(
                Entry(
                    prefix,
                    writtenPrefix,
                    node.items.joinToString(LIST_SEPARATOR, postfix = LIST_SEPARATOR) { (it as? YamlScalar)?.content.orEmpty() },
                    list = true,
                ),
            )
            is YamlScalar -> add(Entry(prefix, writtenPrefix, node.content))
            is YamlNull -> Unit
            else -> Unit
        }
    }

    private fun String.toKebabCase(): String = buildString {
        this@toKebabCase.forEachIndexed { index, c ->
            if (c.isUpperCase() && index > 0 && !this@toKebabCase[index - 1].isUpperCase()) append('-')
            append(c.lowercaseChar())
        }
    }
}
