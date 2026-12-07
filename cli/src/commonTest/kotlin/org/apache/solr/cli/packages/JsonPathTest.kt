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
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNull

class JsonPathTest {

    private val json = """
        {"config":{"requestHandler":{"/my/handler":{"_packageinfo_":{"version":"1.0.0"},"count":3,"tags":["a","b"]}}}}
    """.trimIndent()

    @Test
    fun readsTheBracketAndDotFormsOfVerifyCommands() {
        assertEquals("1.0.0", readJsonPath(json, "$['config'].['requestHandler'].['/my/handler'].['_packageinfo_'].['version']"))
        assertEquals("1.0.0", readJsonPath(json, "$.config.requestHandler[\"/my/handler\"]._packageinfo_.version"))
    }

    @Test
    fun numbersAndArrayElementsReadAsText() {
        assertEquals("3", readJsonPath(json, "$.config.requestHandler['/my/handler'].count"))
        assertEquals("b", readJsonPath(json, "$.config.requestHandler['/my/handler'].tags[1]"))
    }

    @Test
    fun aMissingPathIsNull() {
        assertNull(readJsonPath(json, "$.config.searchComponent"))
        assertNull(readJsonPath(json, "$.config.requestHandler['/my/handler'].tags[5]"))
    }

    @Test
    fun unsupportedSyntaxIsAnError() {
        assertFailsWith<CliktError> { readJsonPath(json, "$..version") }
        assertFailsWith<CliktError> { readJsonPath(json, "config.requestHandler") }
        assertFailsWith<CliktError> { readJsonPath(json, "$.config[?(@.x)]") }
    }
}
