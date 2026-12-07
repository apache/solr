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
import kotlin.test.assertTrue
import org.junit.jupiter.api.BeforeAll

/**
 * Port of the CATS `CompressionTest`: Jetty compresses responses on request. The node and its
 * 45 documents, a response well over the 2048 bytes Jetty compresses from, live for the class.
 */
class CompressionE2ETest : SolrCliTestBase() {

    private val select = "/solr/compression_docs/select?q=*:*&rows=100"

    @BeforeAll
    fun startSolr() {
        classCli.run("start")
        createCollection("compression_docs")
        val docs = (1..45).joinToString(",", "[", "]") { """{"id":"doc$it","name_s":"Document number $it of the compression test"}""" }
        request("/solr/compression_docs/update?commit=true", method = "POST", body = docs).assertStatus(200)
        request(select).assertStatus(200).assertContains("\"numFound\":45")
    }

    @Test
    fun serverDoesNotCompressResponseWithoutAcceptEncodingHeader() {
        val response = request(select).assertStatus(200)
        assertTrue(response.headers.keys.none { it.equals("Content-Encoding", ignoreCase = true) }, response.toString())
    }

    @Test
    fun serverCompressesResponseWhenAcceptEncodingGzipIsRequested() {
        request(select, headers = mapOf("Accept-Encoding" to "gzip"))
            .assertStatus(200)
            .assertHeaderContains("Content-Encoding", "gzip")
    }

    @Test
    fun compressedResponseCanBeDecompressedAndParsed() {
        request(select, headers = mapOf("Accept-Encoding" to "gzip, deflate"))
            .assertHeaderContains("Content-Encoding", "gzip")
            .assertContains("\"status\":0")
    }
}
