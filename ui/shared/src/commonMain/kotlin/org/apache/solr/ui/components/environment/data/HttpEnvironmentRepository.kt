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

package org.apache.solr.ui.components.environment.data

import io.ktor.client.HttpClient
import org.apache.solr.client.apis.NodeApi
import org.apache.solr.client.apis.SystemApi
import org.apache.solr.ui.components.environment.repository.EnvironmentRepository

/**
 * Repository implementation of the [EnvironmentRepository] that makes use
 * of a preconfigured HTTP client for accessing the Solr API.
 *
 * @property httpClient HTTP client to use for accessing the API. The client has to be
 * configured with a default request that includes the host, port and schema. The client
 * should also include the necessary authentication data if authentication / authorization
 * is enabled.
 */
class HttpEnvironmentRepository(
    private val httpClient: HttpClient,
) : EnvironmentRepository {

    private val systemApi = SystemApi("/api", httpClient)
    private val nodeApi = NodeApi("/api", httpClient)

    override suspend fun getSystemData(): Result<SystemData> {
        val response = systemApi.getNodeSystemInfo()

        return when {
            response.success -> Result.success(response.body().toSystemData())
            else -> Result.failure(Exception("Unknown error"))
            // TODO Add proper error handling
        }
    }

    override suspend fun getJavaProperties(): Result<List<JavaProperty>> {
        val response = nodeApi.getNodeProperties()

        return when {
            response.success -> {
                // Map the response data to a list of JavaProperty for better readability
                val javaProperties = response.body()
                    .systemProperties.orEmpty()
                    .map { (key, value) -> key to value }

                Result.success(javaProperties)
            }

            else -> Result.failure(Exception("Unknown error"))
            // TODO Add proper error handling
        }
    }
}
