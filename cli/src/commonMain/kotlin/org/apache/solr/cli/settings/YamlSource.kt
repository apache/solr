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
 */
class YamlSource(text: String) : SettingsSource {

    private val values: Map<String, String> = try {
        buildMap { flatten("", Yaml.default.parseToYamlNode(text)) }
    } catch (_: EmptyYamlDocumentException) {
        // blank, or only comments
        emptyMap()
    }

    override fun get(key: String): String? = values[key]

    private fun MutableMap<String, String>.flatten(prefix: String, node: YamlNode) {
        when (node) {
            is YamlMap -> node.entries.forEach { (name, child) ->
                val part = name.content.toKebabCase()
                flatten(if (prefix.isEmpty()) part else "$prefix.$part", child)
            }
            // ends with the separator, so one item with spaces stays one item
            is YamlList -> put(prefix, node.items.joinToString(LIST_SEPARATOR, postfix = LIST_SEPARATOR) { (it as? YamlScalar)?.content.orEmpty() })
            is YamlScalar -> put(prefix, node.content)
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
