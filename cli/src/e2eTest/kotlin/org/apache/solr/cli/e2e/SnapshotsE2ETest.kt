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
import org.junit.jupiter.api.BeforeAll

/**
 * Port of the CATS `SnapshotsTest`, against one node for the class with a `films` collection that
 * holds documents. They are indexed over HTTP, so that these tests depend on `snapshot` alone.
 * Every test deletes the snapshots it creates, under names no other test uses.
 */
class SnapshotsE2ETest : SolrCliTestBase() {

    @BeforeAll
    fun startSolr() {
        classCli.run("start")
        createCollection("films")
        val docs = (1..10).joinToString(",", "[", "]") { """{"id":"film$it","name":"Film $it"}""" }
        request("/solr/films/update?commit=true", method = "POST", body = docs).assertStatus(200)
        assertTrue(http("/solr/films/select?q=*:*").contains("\"numFound\":10"))
    }

    @Test
    fun snapshotLifecycle() {
        cli.run("snapshot create -c films --snapshot-name snapshot1 --solr-url http://localhost:\${SOLR_PORT}")
            .assertContains("Successfully created snapshot with name snapshot1 for collection films")
        cli.run("snapshot delete -c films --snapshot-name snapshot1 --solr-url http://localhost:\${SOLR_PORT}")
            .assertContains("Successfully deleted snapshot with name snapshot1 for collection films")

        // it can be created again
        cli.run("snapshot create -c films --snapshot-name snapshot1 -z localhost:\${ZK_PORT}")
            .assertContains("Successfully created snapshot with name snapshot1 for collection films")
        cli.run("snapshot delete -c films --snapshot-name snapshot1")
            .assertContains("Successfully deleted snapshot with name snapshot1 for collection films")
    }

    @Test
    fun deletingASnapshotThatDoesNotExistChangesNothing() {
        cli.run("snapshot delete -c films --snapshot-name never_created")
            .assertContains("Snapshot with name never_created does not exist for collection films; nothing to delete.")
        cli.runFail("snapshot delete -c no_such_collection --snapshot-name never_created")
            .assertContains("Failed to delete a snapshot with name never_created for collection no_such_collection")
    }

    @Test
    fun creatingAnExistingSnapshotFails() {
        cli.run("snapshot create -c films --snapshot-name snapshot2")
        cli.runFail("snapshot create -c films --snapshot-name snapshot2")
            .assertContains("Failed to create a snapshot with name snapshot2 for collection films")
        cli.run("snapshot delete -c films --snapshot-name snapshot2")
    }

    @Test
    fun snapshotList() {
        cli.run("snapshot create -c films --snapshot-name snapshot3 --solr-url http://localhost:\${SOLR_PORT}")
        // the /solr context root is still accepted
        cli.run("snapshot list -c films -s http://localhost:\${SOLR_PORT}/solr").assertContains("snapshot3")
        cli.run("snapshot delete -c films --snapshot-name snapshot3 -s http://localhost:\${SOLR_PORT}")
            .assertContains("Successfully deleted snapshot with name snapshot3 for collection films")
    }

    @Test
    fun snapshotListViaSolrConnection() {
        cli.run("snapshot create -c films --snapshot-name snapshot3_conn --solr-connection http://localhost:\${SOLR_PORT}/solr")
        cli.run("snapshot list -c films --solr-connection http://localhost:\${SOLR_PORT}/solr").assertContains("snapshot3_conn")
        cli.run("snapshot delete -c films --snapshot-name snapshot3_conn --solr-connection http://localhost:\${SOLR_PORT}/solr")
            .assertContains("Successfully deleted snapshot with name snapshot3_conn for collection films")
    }

    @Test
    fun snapshotDescribe() {
        cli.run("snapshot create -c films --snapshot-name snapshot4 -s http://localhost:\${SOLR_PORT}")
        cli.run("snapshot describe -c films --snapshot-name snapshot4")
            .assertContains("Name: snapshot4")
            .assertContains("Status: Successful")
            .assertContains("Total number of cores with snapshot: 1")
            .assertContains("leader=true")
        cli.run("snapshot delete -c films --snapshot-name snapshot4")
            .assertContains("Successfully deleted snapshot with name snapshot4 for collection films")
    }

    @Test
    fun snapshotDescribeViaSolrConnection() {
        cli.run("snapshot create -c films --snapshot-name snapshot4_conn --solr-connection http://localhost:\${SOLR_PORT}/solr")
        cli.run("snapshot describe -c films --snapshot-name snapshot4_conn --solr-connection http://localhost:\${SOLR_PORT}/solr")
            .assertContains("Name: snapshot4_conn")
        cli.run("snapshot delete -c films --snapshot-name snapshot4_conn --solr-connection http://localhost:\${SOLR_PORT}/solr")
            .assertContains("Successfully deleted snapshot with name snapshot4_conn for collection films")
    }

    @Test
    fun exportBacksUpTheCollection() {
        // the Solr home is always an allowed path
        val backups = File(cli.expand("\${SOLR_HOME}"), "backups").also { it.mkdirs() }
        cli.run("snapshot export -c films --dest-dir \"$backups\"")
            .assertMatches("Backing up collection films as films_\\d{8}T\\d{6}Z in ")
        assertTrue(backups.listFiles().orEmpty().any { it.name.startsWith("films_") }, backups.list().orEmpty().joinToString())
    }

    @Test
    fun backupCreateListRestoreAndDelete() {
        val location = File(cli.expand("\${SOLR_HOME}"), "incremental").also { it.mkdirs() }
        val where = "--name films_backup --location \"$location\""
        cli.run("backup create -c films $where").assertContains("Backed up collection films to backup films_backup")
        cli.run("backup create -c films $where")
        cli.run("backup list $where").assertContains("Backup films_backup of collection films").assertContains("  1: ")
        cli.run("backup restore -c films_restored --backup-id 1 $where").assertContains("Restored backup films_backup into collection films_restored.")
        awaitTrue("the restored collection has the documents") {
            request("/solr/films_restored/select?q=*:*").let { it.status == 200 && it.body.contains("\"numFound\":10") }
        }
        cli.run("backup create -c films $where")
        cli.run("backup delete --backup-id 0 $where").assertContains("Deleted backup point 0 of backup films_backup.")
        cli.run("backup delete --keep-latest 1 $where")
        cli.run("backup delete --purge-unused $where")
        val left = cli.run("backup list $where --output json")
        left.assertContains("\"backupId\": 2")
        check("\"backupId\": 1" !in left.output) { left.output }
        cli.run("delete -c films_restored --yes")
    }
}
