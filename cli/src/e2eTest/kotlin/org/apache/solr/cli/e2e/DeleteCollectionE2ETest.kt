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

import kotlin.test.Test
import kotlin.test.assertFalse
import kotlin.test.assertTrue
import org.junit.jupiter.api.BeforeAll

/**
 * Port of the CATS `DeleteCollectionTest`, against one node for the class.
 */
class DeleteCollectionE2ETest : SolrCliTestBase() {

    @BeforeAll
    fun startSolr() {
        classCli.run("start")
    }

    @Test
    fun canDeleteCollections() {
        cli.run("create -c COLL_DEFAULT")
        assertTrue(collectionExists("COLL_DEFAULT"))
        cli.run("delete -c COLL_DEFAULT").assertContains("Deleted collection 'COLL_DEFAULT'")
        assertFalse(collectionExists("COLL_DEFAULT"))
        assertTrue(configExists("COLL_DEFAULT"))
    }

    @Test
    fun canDeleteCollectionsWithSolrUrl() {
        cli.run("create -c COLL_SOLR_URL")
        assertTrue(collectionExists("COLL_SOLR_URL"))
        cli.run("delete -c COLL_SOLR_URL --solr-url http://localhost:\${SOLR_PORT}")
        assertFalse(collectionExists("COLL_SOLR_URL"))
        assertTrue(configExists("COLL_SOLR_URL"))
    }

    @Test
    fun canDeleteCollectionsWithSolrConnection() {
        cli.run("create -c COLL_SOLR_CONNECTION")
        assertTrue(collectionExists("COLL_SOLR_CONNECTION"))
        cli.run("delete -c COLL_SOLR_CONNECTION --solr-connection http://localhost:\${SOLR_PORT}/solr")
        assertFalse(collectionExists("COLL_SOLR_CONNECTION"))
        assertTrue(configExists("COLL_SOLR_CONNECTION"))
    }

    @Test
    fun collectionDeleteAlsoDeletesZkConfig() {
        cli.run("create -c COLL_DELETE_CONFIG")
        assertTrue(configExists("COLL_DELETE_CONFIG"))
        cli.run("delete -c COLL_DELETE_CONFIG --delete-config")
        assertFalse(configExists("COLL_DELETE_CONFIG"))
    }

    @Test
    fun deletesAccompanyingZkConfigWithNondefaultName() {
        cli.run("create -c COLL_NONDEFAULT --conf-name NONDEFAULT_CONFIG_NAME")
        assertTrue(configExists("NONDEFAULT_CONFIG_NAME"))
        cli.run("delete -c COLL_NONDEFAULT --delete-config")
        assertFalse(configExists("NONDEFAULT_CONFIG_NAME"))
    }

    @Test
    fun deleteConfigOptionCanOptToLeaveConfigInZk() {
        cli.run("create -c COLL_KEEP_CONFIG")
        assertTrue(configExists("COLL_KEEP_CONFIG"))
        cli.run("delete -c COLL_KEEP_CONFIG")
        assertTrue(configExists("COLL_KEEP_CONFIG"))
    }

    @Test
    fun deletingAMissingCollectionFails() {
        cli.runFail("delete -c COLL_NEVER_CREATED").assertContains("Collection COLL_NEVER_CREATED not found!")
    }
}
