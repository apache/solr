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

package org.apache.solr.cli.auth

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotEquals
import kotlin.test.assertNull
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.boolean
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import org.apache.solr.cli.settings.YamlSource

class BasicAuthTest {

    @Test
    fun theHashIsSolrsSaltedDoubleSha256() {
        // solr:SolrRocks, the reference guide's example
        assertEquals(
            "IV0EHq1OnNrj6gvRCwvFwTrZ1+z1oBbnQdiVC3otuq0=",
            saltedSha256("SolrRocks", "Ndd7LKvVBAaZIF0QAVi1ekCfAJXr1GGfLtRUXhgrF8c="),
        )
    }

    @Test
    fun aStoredCredentialIsHashSpaceSaltWithAFreshSalt() {
        val first = hashPassword("pw")
        val (hash, salt) = first.split(' ')
        assertEquals(saltedSha256("pw", salt), hash)
        assertNotEquals(first, hashPassword("pw"))
    }

    @Test
    fun securityJsonGivesTheUserEveryRoleOverTheTemplate() {
        val json = Json.parseToJsonElement(securityJson("alice", "secret", blockUnknown = true)).jsonObject
        val authentication = json["authentication"]!!.jsonObject
        assertEquals("solr.BasicAuthPlugin", authentication["class"]!!.jsonPrimitive.content)
        assertEquals(true, authentication["blockUnknown"]!!.jsonPrimitive.boolean)
        val (hash, salt) = authentication["credentials"]!!.jsonObject["alice"]!!.jsonPrimitive.content.split(' ')
        assertEquals(saltedSha256("secret", salt), hash)
        assertEquals(setOf("search", "index", "admin", "alice"), authentication["credentials"]!!.jsonObject.keys)
        val authorization = json["authorization"]!!.jsonObject
        assertEquals("solr.RuleBasedAuthorizationPlugin", authorization["class"]!!.jsonPrimitive.content)
        assertEquals(
            listOf("superadmin", "admin", "search", "index"),
            authorization["user-role"]!!.jsonObject["alice"]!!.jsonArray.map { it.jsonPrimitive.content },
        )
        assertEquals("security-edit", authorization["permissions"]!!.jsonArray.first().jsonObject["name"]!!.jsonPrimitive.content)
        assertEquals(false, Json.parseToJsonElement(securityJson("a", "b", blockUnknown = null)).jsonObject["authentication"]!!.jsonObject["blockUnknown"]!!.jsonPrimitive.boolean)
    }

    @Test
    fun enablingCommentsOutTopLevelAuthSettingsAndAppendsNewOnes() {
        val before = "solr.port: 8983\nsolr.auth.type: kerberos\nsolr:\n  credentials: nested\n"
        val after = enableAuthInConfig(before, linkedMapOf("solr.auth.type" to "basic", "solr.credentials" to "u:p \"q\""))
        assertEquals(
            "solr.port: 8983\n# solr.auth.type: kerberos\nsolr:\n  credentials: nested\n\n" +
                "# The following lines were added by 'solr auth enable'\nsolr.auth.type: \"basic\"\nsolr.credentials: \"u:p \\\"q\\\"\"\n",
            after,
        )
        val settings = YamlSource(after)
        assertEquals("basic", settings.get("solr.auth.type"))
        assertEquals("u:p \"q\"", settings.get("solr.credentials"))
    }

    @Test
    fun disablingCommentsOutTheAuthSettings() {
        val before = "solr.port: 8983\nsolr.auth.type: \"basic\"\nsolr.auth.options: \"-Dx=y\"\nsolr.credentials: \"u:p\"\n"
        assertEquals(
            "solr.port: 8983\n# solr.auth.type: \"basic\"\n# solr.auth.options: \"-Dx=y\"\n# solr.credentials: \"u:p\"\n",
            disableAuthInConfig(before),
        )
        assertNull(disableAuthInConfig("solr.port: 8983\n"))
    }
}
