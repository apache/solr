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

package org.apache.solr.cli.example

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotEquals
import kotlin.test.assertTrue
import kotlinx.io.files.Path
import kotlinx.serialization.json.boolean
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import org.apache.solr.cli.auth.saltedSha256
import org.apache.solr.cli.settings.SettingKeys
import org.apache.solr.cli.settings.Settings
import org.apache.solr.cli.settings.YamlSource
import org.apache.solr.cli.utils.SolrJson

class SecureExampleTest {

    @Test
    fun eachRunHasAFreshPasswordOfTwentyLettersAndDigits() {
        val password = SecureExample.password()
        assertTrue(Regex("[A-Za-z0-9]{20}").matches(password), password)
        assertNotEquals(password, SecureExample.password())
    }

    @Test
    fun theSecurityJsonGivesEachAccountItsRoles() {
        val json = SolrJson.parseToJsonElement(SecureExample.securityJson("pw")).jsonObject
        val authentication = json["authentication"]!!.jsonObject
        assertEquals(true, authentication["blockUnknown"]!!.jsonPrimitive.boolean)
        val credentials = authentication["credentials"]!!.jsonObject
        assertEquals(setOf("admin", "index", "search"), credentials.keys)
        credentials.values.forEach {
            val (hash, salt) = it.jsonPrimitive.content.split(' ')
            assertEquals(saltedSha256("pw", salt), hash)
        }
        val authorization = json["authorization"]!!.jsonObject
        val roles = authorization["user-role"]!!.jsonObject.mapValues { (_, v) -> v.jsonArray.map { it.jsonPrimitive.content } }
        assertEquals(mapOf("admin" to listOf("superadmin", "admin"), "index" to listOf("index", "search"), "search" to listOf("search")), roles)
        val collectionAdminRead = authorization["permissions"]!!.jsonArray.map { it.jsonObject }
            .single { it["name"]!!.jsonPrimitive.content == "collection-admin-read" }
        assertEquals(listOf("admin", "search"), collectionAdminRead["role"]!!.jsonArray.map { it.jsonPrimitive.content })
    }

    @Test
    fun theConfigFileGivesBackTheSettingsWhateverThePaths() {
        val home = Path("""C:\Users\Zoë\solr "secure"""")
        val settings = SecureExample.settings(home, "pw")
        val read = Settings(listOf(YamlSource(SecureExample.config(settings))))
        assertEquals(true, read[SettingKeys.SSL_ENABLED])
        assertEquals(Path(home, "tls", "solr-ssl.keystore.p12").toString(), read[SettingKeys.SSL_KEY_STORE])
        assertEquals("pw", read[SettingKeys.SSL_TRUST_STORE_PASSWORD])
        assertEquals(Path(home, "tls", "basicAuth.conf").toString(), read[SettingKeys.AUTH_CLIENT_CONFIG])
        assertEquals("127.0.0.1", read[SettingKeys.ADVERTISE_HOST])
        // the node directories, not tls with the keys and passwords
        assertEquals(listOf("-Dsolr.security.allow.paths=${Path(home, "node1")},${Path(home, "node2")}"), read[SettingKeys.OPTS])
        assertEquals(
            listOf(
                "-DzkCredentialsInjector=org.apache.solr.common.cloud.VMParamsZkCredentialsInjector",
                "-DzkCredentialsProvider=org.apache.solr.common.cloud.DigestZkCredentialsProvider",
                "-DzkACLProvider=org.apache.solr.common.cloud.DigestZkACLProvider",
                "-DzkDigestCredentialsFile=${Path(home, "tls", "zk-credentials.properties")}",
            ),
            read[SettingKeys.ZK_CREDS_AND_ACLS],
        )
    }
}
