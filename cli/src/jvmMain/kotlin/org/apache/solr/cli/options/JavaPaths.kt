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

package org.apache.solr.cli.options

import com.github.ajalt.clikt.core.CliktError
import java.nio.file.Path
import kotlinx.io.files.Path as KxPath
import org.apache.solr.cli.instance.InstanceContext

/**
 * The directories of an [InstanceContext] as [java.nio.file.Path], for code that hands them to the
 * JVM. Asking for a directory that is unknown fails with a message that says how to set it.
 */
internal class JavaPaths(private val context: InstanceContext) {

    val installDirectory: Path get() = required(context.installDir, "install directory", "--install-dir")
    val serverDirectory: Path get() = required(context.serverDir, "server directory", "--server-dir")
    val solrHome: Path get() = required(context.solrHome, "Solr home", "--solr-home")
    val logsDirectory: Path get() = required(context.logsDir, "logs directory", "--logs-dir")
    val pidDirectory: Path get() = required(context.pidDir, "PID directory", "--pid-dir")
    val dataHome: Path? get() = context.dataHome?.let { Path.of(it.toString()) }

    private fun required(path: KxPath?, what: String, flag: String): Path =
        path?.let { Path.of(it.toString()) }
            ?: throw CliktError("Cannot find the Solr $what. Use $flag or set the Solr install directory (--install-dir).")
}
