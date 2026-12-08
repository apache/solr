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

package org.apache.solr.cli.instance

import org.apache.solr.cli.domain.SolrProcess
import org.apache.solr.cli.platform.ProcessManager

/**
 * Finds the Solr processes of this host. A PID file only counts if its process verifiably is a
 * Solr started on that port (see [PidFiles.verifiedPid]); processes without a PID file are found
 * by scanning for the Jetty start command line.
 */
internal class InstanceDiscovery(
    private val processes: ProcessManager,
    private val pidFiles: PidFiles?,
) {

    /** The Solr listening on [port], if any. */
    suspend fun find(port: Int): SolrProcess? {
        val pid = pidFiles?.verifiedPid(port, processes)
            ?: processes.findJavaProcesses("start.jar", SolrArguments.portArgument(port)).firstOrNull()
            ?: return null
        return SolrProcess(pid, port, SolrArguments.scheme(processes.info(pid)?.arguments))
    }

    /** Every running Solr, once each. */
    suspend fun findAll(): List<SolrProcess> {
        val found = linkedMapOf<Long, SolrProcess>()
        pidFiles?.entries()?.keys?.forEach { port ->
            find(port)?.let { found[it.pid] = it }
        }
        for (pid in processes.findJavaProcesses("start.jar")) {
            if (pid in found) continue
            val arguments = processes.info(pid)?.arguments
            // another Jetty application is started with start.jar too, but not on a Solr port
            val port = SolrArguments.listenPort(arguments) ?: continue
            found[pid] = SolrProcess(pid, port, SolrArguments.scheme(arguments))
        }
        return found.values.toList()
    }

    /** Ports whose PID file does not belong to a running Solr any more. */
    suspend fun stalePorts(): List<Int> =
        pidFiles?.entries()?.keys.orEmpty().filter { pidFiles?.verifiedPid(it, processes) == null }
}
