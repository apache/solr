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

import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonArray
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import kotlinx.serialization.json.putJsonObject

/**
 * A JSON Schema of the config file, for editors that complete and check YAML: every setting under
 * its key, with its type, default and environment variable; keys starting with `solr.` that are no
 * setting are allowed, as they reach the nodes, and so is the nested form under `solr`.
 */
fun configFileSchema(keys: List<SettingKey<*>> = SettingKeys.all): JsonObject {
    val settings = buildJsonObject {
        keys.sortedBy { it.key }.forEach { key ->
            putJsonObject(key.key) {
                put("description", "Environment variable ${key.envName}.")
                when (key.type) {
                    SettingType.STRING -> put("type", "string")
                    SettingType.INTEGER -> put("type", "integer")
                    SettingType.BOOLEAN -> put("type", "boolean")
                    SettingType.LIST -> put("type", JsonArray(listOf(JsonPrimitive("array"), JsonPrimitive("string"))))
                }
                if (key.type == SettingType.LIST) putJsonObject("items") { put("type", "string") }
                when (val default = key.default) {
                    null -> Unit
                    is Boolean -> put("default", default)
                    is Number -> put("default", default)
                    is List<*> -> put("default", buildJsonArray { default.forEach { add(JsonPrimitive(it.toString())) } })
                    else -> put("default", default.toString())
                }
            }
        }
    }
    fun level(withProfiles: Boolean) = buildJsonObject {
        put("type", "object")
        put("properties", JsonObject(settings + buildMap {
            put("solr", buildJsonObject { put("type", "object"); put("description", "Settings in nested form, such as solr: {port: 8983}.") })
            if (withProfiles) {
                put("profiles", buildJsonObject {
                    put("type", "object")
                    put("description", "Named sets of settings; the one chosen with --profile, SOLR_PROFILE or solr.profile wins over the top level.")
                    put("additionalProperties", buildJsonObject { put("\$ref", "#/\$defs/profile") })
                })
            }
        }))
        put("patternProperties", buildJsonObject { putJsonObject("^solr\\.") { put("description", "A system property for the nodes.") } })
        put("additionalProperties", false)
    }
    return buildJsonObject {
        put("\$schema", "https://json-schema.org/draft/2020-12/schema")
        put("title", "bin/solr config file")
        level(withProfiles = true).forEach { (name, value) -> put(name, value) }
        putJsonObject("\$defs") { put("profile", level(withProfiles = false)) }
    }
}
