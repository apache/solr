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

class PackagesTest {

    @Test
    fun aPackageIsANameWithAnOptionalVersion() {
        assertEquals("mypkg" to null, parsePackageVersion("mypkg"))
        assertEquals("mypkg" to "1.0.0", parsePackageVersion("mypkg:1.0.0"))
        assertFailsWith<CliktError> { parsePackageVersion("a:b:c") }
        assertFailsWith<CliktError> { parsePackageVersion(":1.0.0") }
    }

    @Test
    fun placeholdersResolveFromSystemThenOverridesThenDefaults() {
        val text = "\${collection}/\${RH}/\${other}/\${package-version}"
        assertEquals(
            "films//handler/x/1.0.0",
            resolvePlaceholders(
                text,
                defaults = mapOf("RH" to "/default", "other" to "x"),
                overrides = mapOf("RH" to "/handler"),
                system = mapOf("collection" to "films", "package-version" to "1.0.0"),
            ),
        )
    }

    @Test
    fun sha512IsLowerCaseHex() {
        assertEquals(
            "ddaf35a193617abacc417349ae20413112e6fa4e89a97ea20a9eeee64b55d39a2192992a274fc1a836ba3c23a3feebbd454d4423643ce80e2a9ac94fa54ca49f",
            sha512Hex("abc".encodeToByteArray()),
        )
    }

    @Test
    fun aKeyOrRepositoryNameIsOneSafeFileName() {
        assertEquals("repo.der", safeFileName("repo.der"))
        listOf("", ".", "..", "../x", "a/b", "a\\b", ".hidden", "a b").forEach {
            assertFailsWith<CliktError>(it) { safeFileName(it) }
        }
    }
}
