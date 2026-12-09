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
import java.io.IOException
import java.nio.file.Files
import java.nio.file.LinkOption
import java.nio.file.StandardCopyOption
import kotlin.test.Test

/** `solr upgrade`: moving the running nodes to another installation. */
class UpgradeE2ETest : SolrCliTestBase() {

    @Test
    fun theNodeMovesToTheOtherInstallation() {
        // A second installation of the same distribution. Hard links save copying it, and unlike
        // symbolic links they keep the real paths inside it, which the security policy needs, and
        // deleting the test directory cannot reach into the distribution through them.
        val dist = File(cli.expand("\${SOLR_DIST}")).toPath()
        val other = File(testDir, "solr-other")
        Files.walk(dist).use { paths ->
            paths.forEach { path ->
                val target = other.toPath().resolve(dist.relativize(path).toString())
                when {
                    Files.isDirectory(path, LinkOption.NOFOLLOW_LINKS) -> Files.createDirectories(target)
                    Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS) ->
                        try {
                            Files.createLink(target, path)
                        } catch (_: IOException) {
                            Files.copy(path, target, StandardCopyOption.COPY_ATTRIBUTES)
                        }
                    else -> Files.copy(path, target, LinkOption.NOFOLLOW_LINKS)
                }
            }
        }

        cli.run("start")
        cli.run("create -c upgraded --conf-dir _default")
        cli.run("upgrade --to ${other.path} --dry-run").assertContains("The checks passed.")
        cli.run("upgrade --to ${other.path}")
            .assertContains("[1/1] Restarting the Solr node on port \${SOLR_PORT}")
            .assertContains("All 1 node(s) run Solr")
        cli.run("upgrade --to ${other.path}").assertContains("already run from ${other.path}")
        cli.run("healthcheck -c upgraded").assertContains("\"status\": \"healthy\"")
        cli.run("delete -c upgraded")
    }
}
