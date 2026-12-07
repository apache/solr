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
import kotlin.test.Test
import kotlin.test.assertTrue

/** Port of the CATS `SecurityManagerTest`: backups only reach the paths Solr was allowed. */
class SecurityManagerE2ETest : SolrCliTestBase() {

    /** A `file:` URL for a directory, without a trailing slash. */
    private fun fileUrl(dir: File) = dir.toURI().toString().trimEnd('/')

    private fun backup(name: String, dir: File) =
        request("/solr/admin/collections?action=BACKUP&name=$name&collection=COLL_NAME&location=${fileUrl(dir)}")

    @Test
    fun allowPathsBackup() {
        // the security policy includes the temp dir, which may hold the test's own directories
        val tmp = File(testDir, "tmp").apply { mkdirs() }.toPath().toRealPath().toFile()
        val backupDir = File(testDir, "backup-dir").apply { mkdirs() }.toPath().toRealPath().toFile()

        cli.withEnv("SOLR_SECURITY_MANAGER_ENABLED" to "true")
            .run(listOf("start", "-Dsolr.security.allow.paths=$backupDir", "-Djava.io.tmpdir=$tmp"))
        createCollection("COLL_NAME")
        backup("test", backupDir).assertStatus(200).assertContains("\"status\":0")

        // Solr is not permitted to write here
        val other = File(testDir, "backup-dir-other").apply { mkdirs() }.toPath().toRealPath().toFile()
        val refused = backup("test-fail", other)
        // Java 24+ has no security manager; Solr's allowPaths check rejects it instead
        assertTrue(Regex("access denied|Could not backup all shards").containsMatchIn(refused.body), refused.toString())
    }
}
