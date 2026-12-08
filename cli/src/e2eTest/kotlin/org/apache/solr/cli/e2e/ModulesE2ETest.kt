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
import kotlin.test.assertTrue

/**
 * Port of the CATS `ModulesTest`: modules enabled by a system property or by the environment.
 * Each test deletes its collection again, the Solr home being shared by the class.
 */
class ModulesE2ETest : SolrCliTestBase() {

    @Test
    fun sqlModule() {
        cli.run("start -Dsolr.modules=sql")
        createCollection("sql_coll")
        request("/solr/sql_coll/sql?stmt=select+id+from+sql_coll+limit+10")
            .assertStatus(200)
            .assertContains("\"docs\":")
            .assertContains("\"EOF\":true")
            .assertContains("\"RESPONSE_TIME\":")
            .also { assertTrue("\"EXCEPTION\"" !in it.body, it.toString()) }
        deleteCollection("sql_coll")
    }

    @Test
    fun icuCollationInAnalysisExtrasModule() {
        cli.withEnv("SOLR_MODULES" to "analysis-extras").run("start")
        uploadConfigset("analysis_extras", analysisExtrasConf())
        createCollection("COLL_NAME", config = "analysis_extras")
        assertTrue(collectionExists("COLL_NAME"))
        deleteCollection("COLL_NAME")
    }

    /** The configset of the CATS `ModulesTest`, in the test files of `solr/packaging`. */
    private fun analysisExtrasConf(): File {
        val conf = "solr/packaging/src/test-files/org/apache/solr/shell/analysis_extras_config/conf"
        val root = generateSequence(File("").absoluteFile) { it.parentFile }.first { File(it, conf).isDirectory }
        return File(root, conf)
    }
}
