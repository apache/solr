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
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import org.apache.solr.cli.utils.SolrJson

/**
 * The value at [path] in the JSON [json], as text; `null` if there is none. Paths are the definite
 * ones of the verify commands: `$` followed by `.name`, `['name']`, `.['name']` or `[index]`.
 */
internal fun readJsonPath(json: String, path: String): String? {
    var current: JsonElement? = SolrJson.parseToJsonElement(json)
    for (step in jsonPathSteps(path)) {
        current = when (val node = current) {
            is JsonObject -> if (step is String) node[step] else null
            is JsonArray -> if (step is Int) node.getOrNull(step) else null
            else -> null
        } ?: return null
    }
    return when (val value = current) {
        null, JsonNull -> null
        is JsonPrimitive -> value.content
        else -> value.toString()
    }
}

private val STEP = Regex("""\.?\[\s*'([^']*)'\s*]|\.?\[\s*"([^"]*)"\s*]|\[(\d+)]|\.([^.\[\]'"\s]+)""")

/** The names (strings) and indexes (ints) along [path]. */
private fun jsonPathSteps(path: String): List<Any> {
    if (!path.startsWith('$')) throw CliktError("Unsupported JSON path (it must start with \$): $path")
    val steps = mutableListOf<Any>()
    var position = 1
    while (position < path.length) {
        val match = STEP.matchAt(path, position)
        if (match == null || path.startsWith("..", position)) throw CliktError("Unsupported JSON path: $path")
        val (single, double, index, name) = match.destructured
        steps += when {
            index.isNotEmpty() -> index.toInt()
            name.isNotEmpty() -> name
            match.groups[1] != null -> single
            else -> double
        }
        position = match.range.last + 1
    }
    return steps
}
