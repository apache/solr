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

package org.apache.solr.cli.e2e

import java.io.File
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertFalse
import kotlin.test.assertTrue
import org.junit.jupiter.api.BeforeAll

/**
 * Port of the CATS `CreateCollectionTest`, against one node for the class. A URL with the context
 * root is accepted without a warning.
 */
class CreateCollectionE2ETest : SolrCliTestBase() {

    @BeforeAll
    fun startSolr() {
        classCli.run("start")
    }

    @Test
    fun createCollection() {
        cli.run("create -c coll_default")
            .assertContains("Created collection 'coll_default'")
            .assertContains("assuming solr url is http://127.0.0.1:\${SOLR_PORT}")
        val types = http("/solr/coll_default/schema/fieldtypes")
        assertContains(types, "\"name\":\"text_general\"")
        assertFalse("\"name\":\"text_fr\"" in types, "the _default configset has no language types")
    }

    @Test
    fun createCollectionUsingSolrUrl() {
        cli.run("create -c coll_solr_url --solr-url http://localhost:\${SOLR_PORT}")
            .assertContains("Created collection 'coll_solr_url'")
            .assertNotContains("assuming solr url")
    }

    @Test
    fun createCollectionUsingLegacySolrUrl() {
        cli.run("create -c coll_legacy_solr_url --solr-url http://localhost:\${SOLR_PORT}/solr")
            .assertContains("Created collection 'coll_legacy_solr_url'")
            .assertNotContains("assuming solr url")
    }

    @Test
    fun createCollectionUsingZookeeper() {
        cli.run("create -c coll_zk -z localhost:\${ZK_PORT}")
            .assertContains("Created collection 'coll_zk'")
            .assertNotContains("assuming solr url")
    }

    @Test
    fun rejectConfDirThatDoesNotExist() {
        cli.runFail("create -c coll_invalid_config_dir --conf-dir /asdf --solr-url http://localhost:\${SOLR_PORT}")
            .assertMatches("Specified configuration directory [/\\\\]asdf not found!")
    }

    @Test
    fun acceptConfDirWithBuiltinConfig() {
        cli.run("create -c coll_builtin_config --conf-dir sample_techproducts_configs --solr-url http://localhost:\${SOLR_PORT}")
            .assertContains("Created collection 'coll_builtin_config'")
    }

    /** SOLR-11033. */
    @Test
    fun acceptConfDirWithMultilingualConfig() {
        cli.run("create -c coll_multilingual --conf-dir _multilingual --solr-url http://localhost:\${SOLR_PORT}")
            .assertContains("Created collection 'coll_multilingual'")
        val types = http("/solr/coll_multilingual/schema/fieldtypes")
        assertContains(types, "\"name\":\"text_fr\"")
        assertContains(types, "\"name\":\"text_en\"")
        request("/solr/coll_multilingual/update?commit=true", method = "POST", body = """[{"id":"fr-1","title_txt_fr":"Les maisons"}]""")
            .assertStatus(200)
        assertContains(http("/solr/coll_multilingual/select?q=title_txt_fr:maison"), "\"numFound\":1")
    }

    @Test
    fun acceptConfDirWithExplicitPathToConfig() {
        val source = File(Distribution.dir, "server/solr/configsets/sample_techproducts_configs")
        assertTrue(source.isDirectory, "$source")
        val config = File(testDir, "config")
        source.copyRecursively(config)
        cli.run("create -c coll_explicit_config_path --conf-dir \"$config\" --solr-url http://localhost:\${SOLR_PORT}")
            .assertContains("Created collection 'coll_explicit_config_path'")
    }

    @Test
    fun acceptConfNameAsConfigName() {
        cli.run("create -c coll_conf_name --conf-name other_conf_name --solr-url http://localhost:\${SOLR_PORT}")
            .assertContains("Created collection 'coll_conf_name'")
            .assertContains("config-set 'other_conf_name'")
    }

    @Test
    fun allowConfigReuseWhenConfNameSpecifiesSameConfig() {
        cli.run("create -c coll_shared_config_1 --conf-name shared_config --solr-url http://localhost:\${SOLR_PORT}")
            .assertContains("Created collection 'coll_shared_config_1'")
            .assertContains("config-set 'shared_config'")
        cli.run("create -c coll_shared_config_2 --conf-name shared_config --solr-url http://localhost:\${SOLR_PORT}")
            .assertContains("Created collection 'coll_shared_config_2'")
            .assertContains("config-set 'shared_config'")
    }

    @Test
    fun createMultishardedCollectionsWhenShardsProvided() {
        cli.run("create -c coll_multishard --shards 2 --solr-url http://localhost:\${SOLR_PORT}")
            .assertContains("Created collection 'coll_multishard'")
            .assertContains("2 shard(s)")
    }

    @Test
    fun createReplicatedCollectionsWhenReplicationFactorProvided() {
        cli.run("create -c coll_replicated --replication-factor 2 --solr-url http://localhost:\${SOLR_PORT}")
            .assertContains("Created collection 'coll_replicated'")
            .assertContains("2 replica(s)")
    }
}
