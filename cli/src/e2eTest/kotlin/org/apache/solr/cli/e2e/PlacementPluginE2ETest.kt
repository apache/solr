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
import kotlin.test.assertTrue

/** Port of the CATS `PlacementPluginTest`: the default placement plugin follows a property or the environment. */
class PlacementPluginE2ETest : SolrCliTestBase() {

    private fun assertPluginLogged(name: String) = assertContains(
        File(logsDir, "solr.log").readText(),
        "Default replica placement plugin set in solr.placementplugin.default to $name",
    )

    @Test
    fun affinityPlacementPluginUsingSysprop() {
        cli.run("start -Dsolr.placementplugin.default=affinity")
        createCollection("COLL_NAME")
        assertTrue(collectionExists("COLL_NAME"))
        assertPluginLogged("affinity")
    }

    @Test
    fun randomPlacementPluginUsingEnv() {
        cli.withEnv("SOLR_PLACEMENTPLUGIN_DEFAULT" to "random").run("start")
        // its own name: the other test's collection may still be in ZooKeeper
        createCollection("COLL_NAME2")
        assertTrue(collectionExists("COLL_NAME2"))
        assertPluginLogged("random")
    }
}
