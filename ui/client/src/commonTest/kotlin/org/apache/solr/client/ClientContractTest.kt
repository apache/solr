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

package org.apache.solr.client

import io.ktor.client.HttpClient
import io.ktor.client.engine.mock.MockEngine
import io.ktor.client.engine.mock.respond
import io.ktor.client.plugins.contentnegotiation.ContentNegotiation
import io.ktor.client.plugins.defaultRequest
import io.ktor.client.request.*
import io.ktor.http.content.*
import io.ktor.http.*
import io.ktor.serialization.kotlinx.json.json
import kotlinx.coroutines.test.runTest
import kotlinx.serialization.json.*
import org.apache.solr.client.apis.*
import org.apache.solr.client.infrastructure.ApiClient
import org.apache.solr.client.models.CategoryRoutedAliasProperties
import org.apache.solr.client.models.CreateAliasRequestBody
import org.apache.solr.client.models.CloneConfigsetRequestBody
import org.apache.solr.client.models.IndexType
import kotlin.test.*

class ClientContractTest {
    @Test
    fun systemResponseRetainsDynamicJsonAndLargeIntegers() = runTest {
        val client = HttpClient(MockEngine { request ->
            assertEquals(HttpMethod.Get, request.method)
            assertEquals("http://example.test:8984/api/node/system", request.url.toString())
            respond("""{"mode":"solrcloud","system":{"count":9007199254740993,"nested":[true,null]},"jvm":{"memory":{"raw":{"max":9007199254740993,"used%":NaN}}},"lucene":{"solr-spec-version":"11"},"solr_home":"/var/solr","unknown":1}""",
                headers = headersOf(HttpHeaders.ContentType, "application/json"))
        }) { install(ContentNegotiation) { json(ApiClient.JSON_DEFAULT) } }
        try {
            val body = SystemApi("http://example.test:8984/api", client).getNodeSystemInfo().body()
            assertEquals("solrcloud", body.mode)
            assertEquals("/var/solr", body.solrHome)
            assertNull(body.zkHost)
            assertEquals(9007199254740993L, body.jvm!!.memory!!.raw!!.max)
            assertTrue(body.jvm.memory.raw.usedPercent!!.isNaN())
            assertEquals("9007199254740993", body.system!!["count"]!!.jsonPrimitive.content)
        } finally { client.close() }
    }

    @Test
    fun unauthorizedResponseRemainsInspectableWithCallerValidationEnabled() = runTest {
        val client = HttpClient(MockEngine { request ->
            assertEquals("Basic dXNlcjpwYXNz", request.headers[HttpHeaders.Authorization])
            respond("not JSON", HttpStatusCode.Unauthorized, headersOf(
                HttpHeaders.WWWAuthenticate to listOf("Basic realm=solr"),
                "X-Solr-Authdata" to listOf("challenge")))
        }) { expectSuccess = true }
        try {
            val response = SystemApi("http://example.test/api", client).getNodeSystemInfo {
                basicAuth("user", "pass")
            }
            assertEquals(401, response.status)
            assertFalse(response.success)
            assertEquals("Basic realm=solr", response.response.headers[HttpHeaders.WWWAuthenticate])
            assertEquals(listOf("challenge"), response.headers["X-Solr-Authdata"] ?: response.headers["x-solr-authdata"])
        } finally { client.close() }
    }

    @Test
    fun propertiesAndConfigsetListUseCallerHostAndBearerToken() = runTest {
        val client = HttpClient(MockEngine { request ->
            assertEquals("Bearer token", request.headers[HttpHeaders.Authorization])
            val body = when (request.url.encodedPath) {
                "/api/node/properties" -> """{"system.properties":{"java.version":"21"}}"""
                "/api/configsets" -> """{"configSets":["a","b"]}"""
                else -> error("Unexpected URL: ${request.url}")
            }
            assertEquals(HttpMethod.Get, request.method)
            assertEquals("example.test", request.url.host)
            assertEquals(8984, request.url.port)
            respond(body, headers = headersOf(HttpHeaders.ContentType, "application/json"))
        }) {
            defaultRequest { url("http://example.test:8984/") }
            install(ContentNegotiation) { json(ApiClient.JSON_DEFAULT) }
        }
        try {
            val properties = NodeApi("/api/", client).getNodeProperties { bearerAuth("token") }.body()
            assertEquals("21", properties.systemProperties!!["java.version"])
            val configsets = ConfigsetsApi("/api/", client).listConfigSet { bearerAuth("token") }.body()
            assertEquals(listOf("a", "b"), configsets.configSets)
        } finally { client.close() }
    }

    @Test
    fun createSerializesJsonWithDynamicProperties() = runTest {
        val client = HttpClient(MockEngine { request ->
            assertEquals(HttpMethod.Post, request.method)
            assertEquals("/api/configsets", request.url.encodedPath)
            assertEquals(ContentType.Application.Json, request.body.contentType)
            val body = Json.parseToJsonElement((request.body as TextContent).text).jsonObject
            assertEquals(JsonPrimitive("new"), body["name"])
            assertEquals(JsonPrimitive("base"), body["baseConfigSet"])
            assertEquals(JsonPrimitive(false), body["properties"]!!.jsonObject["immutable"])
            respond("{}", headers = headersOf(HttpHeaders.ContentType, "application/json"))
        }) { install(ContentNegotiation) { json(ApiClient.JSON_DEFAULT) } }
        try {
            ConfigsetsApi("http://example.test/api", client).cloneExistingConfigSet(
                CloneConfigsetRequestBody("new", "base", mapOf("immutable" to JsonPrimitive(false)))).body()
        } finally { client.close() }
    }

    @Test
    fun uploadSendsZipBytesAndEncodesNameAsOnePathSegment() = runTest {
        val bytes = byteArrayOf(0x50, 0x4b, 0, -1, 34, 10)
        val client = HttpClient(MockEngine { request ->
            assertEquals(HttpMethod.Put, request.method)
            assertEquals("/api/configsets/a%20b%2Fc%25%23", request.url.encodedPath)
            assertEquals("true", request.url.parameters["overwrite"])
            assertEquals("false", request.url.parameters["cleanup"])
            assertEquals(ContentType("application", "zip"), request.body.contentType)
            assertContentEquals(bytes, (request.body as OutgoingContent.ByteArrayContent).bytes())
            respond("{}", headers = headersOf(HttpHeaders.ContentType, "application/json"))
        }) { install(ContentNegotiation) { json(ApiClient.JSON_DEFAULT) } }
        try {
            ConfigsetsApi("http://example.test/api/", client).uploadConfigSet("a b/c%#", bytes, true, false).body()
        } finally { client.close() }
    }

    @Test
    fun aliasesDecodeTypedResponseOutsideTheUiOperations() = runTest {
        val client = HttpClient(MockEngine { request ->
            assertEquals("/api/aliases", request.url.encodedPath)
            respond("""{"aliases":{"catalog":{"collections":["books"]}}}""",
                headers = headersOf(HttpHeaders.ContentType, "application/json"))
        }) { install(ContentNegotiation) { json(ApiClient.JSON_DEFAULT) } }
        try {
            assertEquals(listOf("books"), AliasesApi("http://example.test/api", client).getAliases().body().aliases!!["catalog"]!!.collections)
        } finally { client.close() }
    }

    @Test
    fun arbitraryJsonQueryRetainsDynamicResponseFields() = runTest {
        val query = Json.parseToJsonElement("""{"query":"*:*","params":{"rows":1}}""")
        val client = HttpClient(MockEngine { request ->
            assertEquals("/api/collections/books/select", request.url.encodedPath)
            assertEquals(query, Json.parseToJsonElement((request.body as TextContent).text))
            respond("""{"response":{"numFound":1,"docs":[{"id":"book"}]}}""",
                headers = headersOf(HttpHeaders.ContentType, "application/json"))
        }) { install(ContentNegotiation) { json(ApiClient.JSON_DEFAULT) } }
        try {
            val response = QueryingApi("http://example.test/api", client).jsonQuery(IndexType.collections, "books", query).body()
            assertEquals("book", response["response"]!!.jsonObject["docs"]!!.jsonArray[0].jsonObject["id"]!!.jsonPrimitive.content)
        } finally { client.close() }
    }

    @Test
    fun rawNodeDataRetainsBytesAndHierarchicalPath() = runTest {
        val bytes = byteArrayOf(0, -1, 10, 34)
        val client = HttpClient(MockEngine { request ->
            assertEquals("/api/cluster/zookeeper/data/configs/a%20b/file", request.url.encodedPath)
            respond(bytes, headers = headersOf(HttpHeaders.ContentType, "application/vnd.apache.solr.raw"))
        })
        try {
            assertContentEquals(bytes, ZookeeperReadApi("http://example.test/api", client).readNode("/configs/a b/file").body())
        } finally { client.close() }
    }

    @Test
    fun bulkSchemaChangesRetainOperationTypesAndArbitraryFields() = runTest {
        val change = Json.parseToJsonElement(
            """{"operationType":"replace-field","name":"price","type":"pdouble","stored":true,"custom":23}""",
        ).jsonObject
        val client = HttpClient(MockEngine { request ->
            assertEquals("/api/collections/books/schema/bulk", request.url.encodedPath)
            assertEquals(JsonArray(listOf(change)), Json.parseToJsonElement((request.body as TextContent).text))
            respond("{}", headers = headersOf(HttpHeaders.ContentType, "application/json"))
        }) { install(ContentNegotiation) { json(ApiClient.JSON_DEFAULT) } }
        try {
            SchemaApi("http://example.test/api", client)
                .bulkSchemaModification(IndexType.collections, "books", listOf(change)).body()
        } finally { client.close() }
    }

    @Test
    fun routedAliasUsesServerDiscriminatorNames() = runTest {
        val client = HttpClient(MockEngine { request ->
            val body = Json.parseToJsonElement((request.body as TextContent).text).jsonObject
            val router = body["routers"]!!.jsonArray.single().jsonObject
            assertEquals(JsonPrimitive("category"), router["type"])
            assertEquals(JsonPrimitive("category_s"), router["field"])
            respond("{}", headers = headersOf(HttpHeaders.ContentType, "application/json"))
        }) { install(ContentNegotiation) { json(ApiClient.JSON_DEFAULT) } }
        try {
            AliasesApi("http://example.test/api", client).createAlias(
                CreateAliasRequestBody(name = "byCategory", routers = listOf(CategoryRoutedAliasProperties("category_s"))),
            ).body()
        } finally { client.close() }
    }


    @Test
    fun nodeChildrenAcceptEmptyAndHierarchicalPaths() = runTest {
        for ((path, expected) in listOf(
            "" to "/api/cluster/zookeeper/children",
            "/configs/a b" to "/api/cluster/zookeeper/children/configs/a%20b",
        )) {
            val client = HttpClient(MockEngine { request ->
                assertEquals(expected, request.url.encodedPath)
                respond("{}", headers = headersOf(HttpHeaders.ContentType, "application/json"))
            }) { install(ContentNegotiation) { json(ApiClient.JSON_DEFAULT) } }
            try {
                ZookeeperReadApi("http://example.test/api", client).listNodes(path).body()
            } finally { client.close() }
        }
    }

}
