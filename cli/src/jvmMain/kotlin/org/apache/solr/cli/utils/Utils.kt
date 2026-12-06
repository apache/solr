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

package org.apache.solr.cli.utils

import io.ktor.client.HttpClient
import io.ktor.client.plugins.contentnegotiation.ContentNegotiation
import io.ktor.client.plugins.defaultRequest
import io.ktor.http.ContentType
import io.ktor.http.contentType
import io.ktor.serialization.kotlinx.json.json

object Utils {

    private val httpClient = HttpClient {
        install(ContentNegotiation) {
            json(SolrJson)
        }
        defaultRequest {
            contentType(ContentType.Application.Json)
        }
    }

    /**
     * Returns an application-wide client.
     *
     * The caller should not close this client manually, as it is closed at process exit.
     */
    fun getHttpClient(credentials: String?) = httpClient

    /**
     * Creates a new HTTP client that is used and managed by the caller.
     *
     * The caller is responsible for closing the client.
     */
    fun createHttpClient(credentials: String?) = HttpClient {
        install(ContentNegotiation) {
            json(SolrJson)
        }
        defaultRequest {
            contentType(ContentType.Application.Json)
        }
    }
}
