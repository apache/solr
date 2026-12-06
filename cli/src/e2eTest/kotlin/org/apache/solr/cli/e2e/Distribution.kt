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

import java.io.File

/** The unpacked Solr distribution the end-to-end tests run against. It is never modified. */
object Distribution {

    val dir: File by lazy { locate() }

    /** The installed launcher (`bin/solr`, `bin/solr.bat`, `lib`), built by the `installDist` task. */
    val launcherDir: File by lazy {
        val path = System.getProperty("solr.cli.launcher")
        checkNotNull(path) { "solr.cli.launcher is not set; run the tests through Gradle's e2eTest task" }
        File(path).also { check(File(it, "bin").isDirectory) { "No launcher in $path; run installDist first" } }
    }

    private fun locate(): File {
        System.getProperty("solr.cli.dist")?.takeIf { it.isNotBlank() }?.let { path ->
            return File(path).also { check(isDistribution(it)) { "-Psolr.dist=$path is not a Solr distribution (no server/start.jar)" } }
        }
        val root = generateSequence(File("").absoluteFile) { it.parentFile }
            .firstOrNull { File(it, "solr/packaging").isDirectory }
        val build = root?.let { File(it, "solr/packaging/build") }
        val candidate = build?.let { File(it, "dev").takeIf(::isDistribution) }
            ?: build?.listFiles { f -> f.isDirectory && f.name.startsWith("solr-") && !f.name.endsWith("-slim") }
                ?.sorted()?.firstOrNull(::isDistribution)
        return candidate ?: error(
            "No Solr distribution found. Build one with './gradlew -p solr/packaging dev' " +
                "or pass -Psolr.dist=<directory>.",
        )
    }

    private fun isDistribution(dir: File) = File(dir, "server/start.jar").isFile
}
