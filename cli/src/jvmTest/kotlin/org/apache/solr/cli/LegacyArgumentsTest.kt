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

package org.apache.solr.cli

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class LegacyArgumentsTest {

    private val warnings = StringBuilder()

    private fun rewrite(vararg args: String) = legacyArguments(args.toList()) { warnings.append(it) }

    @Test
    fun configWithOptionsIsTheCollectionConfig() {
        assertEquals(listOf("config", "collection", "-c", "films"), rewrite("config", "-c", "films"))
        assertEquals(listOf("--config", "f.yaml", "config", "collection", "--name", "x"), rewrite("--config", "f.yaml", "config", "--name", "x"))
        assertTrue("deprecated" in warnings)
    }

    @Test
    fun everythingElseIsLeftAlone() {
        listOf(
            listOf("config", "show"),
            listOf("config", "--help"),
            listOf("config"),
            listOf("status", "-p", "8983"),
            listOf("--config", "config", "status"),
        ).forEach { assertEquals(it, rewrite(*it.toTypedArray())) }
        assertEquals("", warnings.toString())
    }
}
