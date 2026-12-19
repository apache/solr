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

import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.decodeFromJsonElement
import org.apache.solr.client.models.NodeSystemResponse
import org.apache.solr.client.models.Vendor

private val systemInformationJson = Json {
    ignoreUnknownKeys = true
    allowSpecialFloatingPointValues = true
}

/** Converts the API response to the environment values displayed by the UI. */
internal fun NodeSystemResponse.toSystemData() = SystemData(
    mode = when (mode) {
        "solrcloud" -> SystemMode.SolrCloud
        "std" -> SystemMode.Standalone
        else -> SystemMode.Unknown
    },
    zkHost = zkHost.orEmpty(),
    solrHome = solrHome.orEmpty(),
    coreRoot = coreRoot.orEmpty(),
    node = node.orEmpty(),
    lucene = lucene?.let {
        Versions(
            solrSpecVersion = it.solrSpecVersion.orEmpty(),
            solrImplVersion = it.solrImplVersion.orEmpty(),
            luceneSpecVersion = it.luceneSpecVersion.orEmpty(),
            luceneImplVersion = it.luceneImplVersion.orEmpty(),
        )
    } ?: Versions(),
    jvm = jvm?.let { jvm ->
        JvmData(
            version = jvm.version.orEmpty(),
            name = jvm.name.orEmpty(),
            spec = jvm.spec.toRuntimeInfo(),
            jre = jvm.jre.toRuntimeInfo(),
            vm = jvm.vm.toRuntimeInfo(),
            processors = jvm.processors ?: 0,
            memory = jvm.memory?.let { memory ->
                JvmMemory(
                    free = memory.free.orEmpty(),
                    total = memory.total.orEmpty(),
                    max = memory.max.orEmpty(),
                    used = memory.used.orEmpty(),
                    raw = memory.raw?.let {
                        JvmMemoryRaw(
                            free = it.free ?: 0L,
                            total = it.total ?: 0L,
                            max = it.max ?: 0L,
                            used = it.used ?: 0L,
                            usedPercentage = it.usedPercent ?: 0.0,
                        )
                    } ?: JvmMemoryRaw(),
                )
            } ?: JvmMemory(),
            jmx = jvm.jmx?.let {
                Jmx(
                    classpath = it.classpath.orEmpty(),
                    commandLineArgs = it.commandLineArgs.orEmpty(),
                    startTime = it.startTime.orEmpty(),
                    upTimeMS = it.upTimeMS ?: 0L,
                )
            } ?: Jmx(),
        )
    } ?: JvmData(),
    security = SecurityConfig(tls = security?.tls ?: false),
    system = system?.let {
        systemInformationJson.decodeFromJsonElement<SystemInformation>(JsonObject(it))
    } ?: SystemInformation(),
)

private fun Vendor?.toRuntimeInfo() = JavaRuntimeInfo(
    version = this?.version.orEmpty(),
    vendor = this?.vendor.orEmpty(),
    name = this?.name,
)
