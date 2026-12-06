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

package org.apache.solr.cli.services

import com.github.ajalt.clikt.core.BaseCliktCommand
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import org.apache.solr.cli.EchoUtils.info
import org.apache.solr.cli.EchoUtils.warn
import org.apache.solr.cli.domain.UserLimits
import org.apache.solr.cli.platform.platform

internal object UserLimitsChecker {

    /**
     * Checks the user limits (ulimit) and echos warnings if any of the values is below [minLimits].
     * Nothing is reported on operating systems that have no such limits.
     *
     * @param minLimits The values to check against the user limits.
     */
    suspend fun BaseCliktCommand<*>.checkUserLimits(
        minLimits: UserLimits,
    ) = withContext(Dispatchers.IO) {
        val limits = platform().limits.read() ?: return@withContext
        val warnings = limits.warnings(minLimits)
        warnings.forEach { warn(message = it) }
        if (warnings.isNotEmpty()) info("To suppress ulimit warnings, set solr.ulimit.checks.enabled to false")
    }

    /** Warning texts for every limit of [this] that is below [min]. */
    internal fun UserLimits.warnings(min: UserLimits): List<String> = buildList {
        fun check(name: String, current: Long, minimum: Long, unlimited: Boolean) {
            if (!unlimited && current < minimum) add(
                "Your $name limit is currently $current.\n" +
                    "  It should be set to $minimum to avoid operational disruption.",
            )
        }
        check("open file", openFiles, min.openFiles, isOpenFilesUnlimited)
        check("max processes", maxProcesses, min.maxProcesses, isMaxProcessesUnlimited)
        check("virtual memory", virtualMemory, min.virtualMemory, isVirtualMemoryUnlimited)
        check("max memory", maxMemory, min.maxMemory, isMaxMemoryUnlimited)
    }
}
