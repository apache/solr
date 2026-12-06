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

import com.github.ajalt.clikt.core.CliktError
import kotlinx.io.files.Path
import kotlinx.io.files.SystemFileSystem

/** Reads which Solr version an installation has. */
internal object SolrVersion {

    private val CORE_JAR = Regex("""solr-core-(.+)\.jar""")

    /** The version of the installation in [installDir], taken from its `solr-core` jar; `null` if there is none. */
    fun of(installDir: Path): String? {
        val lib = Path(installDir, "server", "solr-webapp", "webapp", "WEB-INF", "lib")
        if (!SystemFileSystem.exists(lib)) return null
        return SystemFileSystem.list(lib).firstNotNullOfOrNull { CORE_JAR.matchEntire(it.name)?.groupValues?.get(1) }
    }

    /** Like [of] but fails with a message the user can act on. */
    fun require(installDir: Path?): String = installDir?.let(::of)
        ?: throw CliktError("No Solr installation found. Point --install-dir or SOLR_INSTALL_DIR to a Solr distribution.")
}
