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

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class SettingKeysTest {

    @Test
    fun everyKeyFollowsNamingRules() {
        for (key in SettingKeys.all) {
            assertTrue(key.key.startsWith("solr."), "${key.key} must start with solr.")
            assertTrue(key.envName.startsWith("SOLR_"), "${key.envName} must start with SOLR_")
            assertTrue(
                key.key.all { it.isLowerCase() || it.isDigit() || it == '.' || it == '-' },
                "${key.key} must be lower-case, dot separated, kebab-case words",
            )
            if (key.isBoolean) {
                assertTrue(key.key.endsWith(".enabled"), "${key.key} is boolean and must end in .enabled")
            }
        }
    }

    @Test
    fun noDuplicateEnvNamesOrKeys() {
        val envDuplicates = SettingKeys.all.groupBy { it.envName }.filterValues { it.size > 1 }.keys
        val keyDuplicates = SettingKeys.all.groupBy { it.key }.filterValues { it.size > 1 }.keys
        assertEquals(emptySet(), envDuplicates)
        assertEquals(emptySet(), keyDuplicates)
    }

    @Test
    fun noKeyIsAlsoTheParentOfAnotherKey() {
        // A scalar and a map cannot share a YAML path.
        val keys = SettingKeys.all.map { it.key }
        for (key in keys) {
            assertTrue(keys.none { it.startsWith("$key.") }, "$key is also a parent of another key")
        }
    }

    @Test
    fun theNodeWaitsForZooKeeperAsLongAsTheClientTimeout() {
        // SOLR-18630: the startup wait for ZooKeeper is solr.zookeeper.client.timeout, in milliseconds
        assertEquals(emptyList(), SettingKeys.all.map { it.key }.filter { it == "solr.zk.wait" })
        assertEquals(30_000, SettingKeys.ZK_CLIENT_TIMEOUT_MS.default)
    }
}
