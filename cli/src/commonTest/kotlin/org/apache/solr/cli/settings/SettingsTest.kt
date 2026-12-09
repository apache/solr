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
import kotlin.test.assertFailsWith
import kotlin.test.assertNull

class SettingsTest {

    private val port = SettingKey.int("solr.port", default = 8983)
    private val keyStore = SettingKey.string("solr.ssl.key-store")
    private val gcOptions = SettingKey.list("solr.java.gc.options", default = emptyList())

    @Test
    fun envNameIsDerivedFromKey() {
        assertEquals("SOLR_SSL_KEY_STORE", envNameOf("solr.ssl.key-store"))
        assertEquals("SOLR_PORT", envNameOf("solr.port"))
        assertEquals("SOLR_ZK_CLIENT_TIMEOUT", port.let { envNameOf("solr.zk.client-timeout") })
    }

    @Test
    fun keysWithoutSolrPrefixAreRejected() {
        assertFailsWith<IllegalArgumentException> { SettingKey.string("port") }
    }

    @Test
    fun flagBeatsEnvBeatsYamlBeatsDefault() {
        val flags = MapSource(mapOf("solr.port" to "1"))
        val env = EnvSource(mapOf("SOLR_PORT" to "2"))
        val yaml = YamlSource("solr:\n  port: 3\n")

        assertEquals(1, Settings(listOf(flags, env, yaml))[port])
        assertEquals(2, Settings(listOf(env, yaml))[port])
        assertEquals(3, Settings(listOf(yaml))[port])
        assertEquals(8983, Settings(emptyList())[port])
    }

    @Test
    fun unknownYamlKeysKeepTheirSpelling() {
        val yaml = YamlSource(
            "solr:\n  port: 3\n  autoSoftCommit:\n    maxTime: 3000\nsolr.allowUrls:\n  - http://a\n  - http://b\nlogging: true\n",
            knownKeys = setOf("solr.port"),
        )
        assertEquals(
            mapOf("solr.autoSoftCommit.maxTime" to "3000", "solr.allowUrls" to "http://a,http://b", "logging" to "true"),
            yaml.unknownEntries(),
        )
    }

    @Test
    fun nodePropertiesAreTheUnknownSolrKeysAndTheFirstSourceWins() {
        val first = YamlSource("solr.a: 1\nother: x\n", knownKeys = emptySet())
        val second = YamlSource("solr.a: 2\nsolr.b: 3\n", knownKeys = emptySet())
        assertEquals(mapOf("solr.a" to "1", "solr.b" to "3"), Settings(listOf(first, second)).nodeProperties())
    }

    @Test
    fun aYamlFileOfOnlyCommentsHasNoSettings() {
        assertNull(YamlSource("# solr.port: 3\n\n# another comment\n").get("solr.port"))
    }

    @Test
    fun yamlNestedKeysAreFlattened() {
        val yaml = YamlSource("solr:\n  ssl:\n    key-store: /etc/ks.p12\n")
        assertEquals("/etc/ks.p12", Settings(listOf(yaml))[keyStore])
    }

    @Test
    fun yamlCamelCaseKeysAreNormalizedToKebabCase() {
        val yaml = YamlSource("solr:\n  ssl:\n    keyStore: /etc/ks.p12\n")
        assertEquals("/etc/ks.p12", Settings(listOf(yaml))[keyStore])
    }

    @Test
    fun yamlListsAreSplitIntoList() {
        val yaml = YamlSource("solr:\n  java:\n    gc:\n      options:\n        - -XX:A\n        - -XX:B\n")
        assertEquals(listOf("-XX:A", "-XX:B"), Settings(listOf(yaml))[gcOptions])
    }

    @Test
    fun aYamlListOfOneItemKeepsTheSpacesOfTheItem() {
        val yaml = YamlSource("solr:\n  java:\n    gc:\n      options:\n        - \"-Dsome.dir=/opt/my solr\"\n")
        assertEquals(listOf("-Dsome.dir=/opt/my solr"), Settings(listOf(yaml))[gcOptions])
    }

    @Test
    fun aYamlListItemWithSpacesStaysOneElement() {
        val yaml = YamlSource("solr:\n  java:\n    gc:\n      options:\n        - \"-Dx=C:/Program Files/y\"\n        - -XX:B\n")
        assertEquals(listOf("-Dx=C:/Program Files/y", "-XX:B"), Settings(listOf(yaml))[gcOptions])
    }

    @Test
    fun blankEnvironmentValueIsTreatedAsUnset() {
        val env = EnvSource(mapOf("SOLR_PORT" to ""))
        assertEquals(8983, Settings(listOf(env))[port])
    }

    @Test
    fun envSourceIgnoresUnrelatedVariables() {
        val env = EnvSource(mapOf("PATH" to "/bin"))
        assertNull(Settings(listOf(env)).getOrNull(keyStore))
    }

    @Test
    fun missingSettingWithoutDefaultThrowsAndGetOrNullReturnsNull() {
        val settings = Settings(emptyList())
        assertNull(settings.getOrNull(keyStore))
        assertFailsWith<MissingSettingException> { settings[keyStore] }
    }

    @Test
    fun unparsableValueNamesTheKeyAndTheEnvironmentVariable() {
        val error = assertFailsWith<IllegalArgumentException> {
            Settings(listOf(MapSource(mapOf("solr.port" to "abc"))))[port]
        }
        assertEquals(true, "solr.port" in error.message.orEmpty() && "SOLR_PORT" in error.message.orEmpty())
    }

    @Test
    fun valueOfNamesTheSourceOrTheDefault() {
        val settings = Settings(listOf(MapSource(mapOf("solr.ssl.key-store" to "k.p12")), EnvSource(mapOf("SOLR_PORT" to "2")), YamlSource("solr.java.gc.options: [-a, -b]\n")))
        assertEquals(SettingValue("k.p12", "flag"), settings.valueOf(keyStore))
        assertEquals(SettingValue("2", "env SOLR_PORT"), settings.valueOf(port))
        assertEquals(SettingValue("-a\n-b\n", CONFIG_FILE_ORIGIN), settings.valueOf(gcOptions))
        assertEquals(SettingValue("8983", DEFAULT_ORIGIN), Settings(emptyList()).valueOf(port))
        assertNull(Settings(emptyList()).valueOf(keyStore))
    }

    @Test
    fun displayValueMasksSecrets() {
        assertEquals(MASK, displayValue("solr.ssl.key-store-password", "pw"))
        assertEquals(MASK, displayValue("solr.credentials", "a:b"))
        assertEquals("-Dbasicauth=$MASK -DzkDigestPassword=$MASK -Xss1m", displayValue("solr.opts", "-Dbasicauth=a:b\n-DzkDigestPassword=x\n-Xss1m\n"))
        assertEquals("8983", displayValue("solr.port", "8983"))
    }

    @Test
    fun aProfileWinsOverTheTopLevel() {
        val text = "solr.port: 1\nsolr.zk.host: zk0\nprofiles:\n  prod:\n    solr.zk.host: zk1\n    solr.autoSoftCommit.maxTime: 5\n  test:\n    solr:\n      zk:\n        host: zk2\n"
        val prod = YamlSource(text, profile = "prod")
        assertEquals("zk1", prod.get("solr.zk.host"))
        assertEquals("1", prod.get("solr.port"))
        assertEquals("config file, profile prod", prod.origin("solr.zk.host"))
        assertEquals(CONFIG_FILE_ORIGIN, prod.origin("solr.port"))
        assertEquals(mapOf("solr.autoSoftCommit.maxTime" to "5"), prod.unknownEntries())
        assertEquals("zk2", YamlSource(text, profile = "test").get("solr.zk.host"))
        assertEquals("zk0", YamlSource(text).get("solr.zk.host"))
        assertEquals(emptyMap(), YamlSource(text).unknownEntries(), "profiles are no unknown keys")
        assertEquals(setOf("prod", "test"), YamlSource(text).profileNames)
        val missing = assertFailsWith<IllegalArgumentException> { YamlSource(text, profile = "qa") }
        assertEquals("The config file has no profile 'qa'; its profiles are prod, test.", missing.message)
    }
}
