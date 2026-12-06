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

package org.apache.solr.cli.data

import kotlin.test.Test
import kotlin.test.assertEquals
import org.apache.solr.cli.utils.SolrJson

class SystemDataTest {

    @Test
    fun decodesTheInfoSystemResponseOfACloudNodeAndIgnoresTheRest() {
        val response = """
            {"responseHeader":{"status":0,"QTime":3},
             "mode":"solrcloud","zkHost":"127.0.0.1:21000/solr","solr_home":"/var/solr",
             "lucene":{"solr-spec-version":"11.0.0"},"jvm":{"name":"OpenJDK"}}
        """.trimIndent()
        val data = SolrJson.decodeFromString<SystemData>(response)
        assertEquals(SystemMode.SolrCloud, data.mode)
        assertEquals("127.0.0.1:21000/solr", data.zkHost)
    }

    @Test
    fun decodesAStandaloneNodeWithoutZkHost() {
        val data = SolrJson.decodeFromString<SystemData>("""{"responseHeader":{"status":0},"mode":"std"}""")
        assertEquals(SystemMode.Standalone, data.mode)
        assertEquals("", data.zkHost)
    }
}
