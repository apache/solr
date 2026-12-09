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
import java.nio.file.Files
import kotlin.test.Test
import kotlin.test.assertTrue
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.condition.DisabledOnOs
import org.junit.jupiter.api.condition.OS

/**
 * Port of the CATS `ZkTest`, against one node for the class with its embedded ZooKeeper. Local
 * files are given by absolute path, as the CLI runs in the test JVM and shares its working
 * directory.
 */
class ZkE2ETest : SolrCliTestBase() {

    @BeforeAll
    fun startSolr() {
        classCli.run("start -DminStateByteLenForCompression=0")
        // start returns once the port listens, before the node has uploaded _default
        awaitTrue("the node to publish the _default configset", seconds = 30) { configExists("_default") }
    }

    @Test
    fun shortHelp() {
        cli.run("zk ls -h").assertContains("Usage: solr zk ls")
    }

    @Test
    fun aMissingPathPrintsTheUsage() {
        cli.tryRun("zk ls").assertContains("Usage: solr zk ls")
    }

    @Test
    fun longHelp() {
        cli.run("zk -h").assertContains("Usage: solr zk").assertContains("updateacls").assertContains("cluster")
    }

    @Test
    fun listingOutFiles() {
        cli.run("zk ls / -z localhost:\${ZK_PORT} --recursive").assertContains("aliases.json")
    }

    @Test
    fun unreachableZooKeeperReportsAConnectionTimeout() {
        cli.runFail("zk ls / -z 127.0.0.1:1 --timeout 2000")
            .assertContains("ZooKeeper did not respond within the connection timeout")
            .assertNotContains("Could not complete ls operation")
    }

    @Test
    fun connectingViaVariousSolrUrlsAndZkHosts() {
        cli.run("zk ls / --solr-url http://localhost:\${SOLR_PORT}").assertContains("aliases.json")
        cli.run("zk ls / --solr-connection http://localhost:\${SOLR_PORT}").assertContains("aliases.json")
        cli.run("zk ls / --solr-connection localhost:\${ZK_PORT}").assertContains("aliases.json")
        cli.run("zk ls / -s http://localhost:\${SOLR_PORT}").assertContains("aliases.json")
        cli.run("zk ls /").assertContains("aliases.json").assertContains("assuming solr url")
        cli.run("zk ls / -z localhost:\${ZK_PORT}").assertContains("aliases.json")
        cli.run("zk ls / --zk-host localhost:\${ZK_PORT}").assertContains("aliases.json")
    }

    @Test
    fun copyingFilesAround() {
        listOf("myfile.txt", "myfile2.txt", "myfile3.txt").forEach { write(it, "") }

        cli.run("zk cp \${TEST_DIR}/myfile.txt zk:/myfile.txt -z localhost:\${ZK_PORT}")
            .assertContains("Copying from '\${TEST_DIR}/myfile.txt' to 'zk:/myfile.txt'. ZooKeeper at localhost:\${ZK_PORT}")
        cli.run("zk ls / -z localhost:\${ZK_PORT}").assertContains("myfile.txt")

        cli.run("zk cp \${TEST_DIR}/myfile2.txt zk:myfile2.txt -z localhost:\${ZK_PORT}")
        cli.run("zk ls / -z localhost:\${ZK_PORT}").assertContains("myfile2.txt")

        cli.run("zk cp \${TEST_DIR}/myfile3.txt zk:/myfile3.txt -z localhost:\${ZK_PORT}")
        cli.run("zk ls / -z localhost:\${ZK_PORT}").assertContains("myfile3.txt")

        cli.run("zk cp zk:/ -r \"\${TEST_DIR}/recursive_download/\"")
        val download = File(testDir, "recursive_download")
        listOf("myfile.txt", "myfile2.txt", "myfile3.txt").forEach { assertTrue(File(download, it).exists(), it) }
    }

    @Test
    fun movingAndRemovingZnodes() {
        write("moved.txt", "")
        cli.run("zk cp \${TEST_DIR}/moved.txt zk:/moved.txt -z localhost:\${ZK_PORT}")
        cli.run("zk mv zk:/moved.txt zk:/moved2.txt -z localhost:\${ZK_PORT}")
        cli.run("zk ls / -z localhost:\${ZK_PORT}").assertContains("moved2.txt").assertNotContains("moved.txt")
        cli.run("zk rm /moved2.txt -z localhost:\${ZK_PORT}")
        cli.run("zk ls / -z localhost:\${ZK_PORT}").assertNotContains("moved2.txt")
        cli.runFail("zk rm /zookeeper -r -z localhost:\${ZK_PORT}").assertContains("You may not remove")
    }

    @Test
    fun mkrootFailsOnAnExistingPathOnlyWhenAsked() {
        cli.run("zk mkroot /e2e_root -z localhost:\${ZK_PORT}")
        cli.run("zk mkroot /e2e_root -z localhost:\${ZK_PORT}")
        cli.runFail("zk mkroot /e2e_root --fail-on-exists -z localhost:\${ZK_PORT}").assertContains("already exists")
    }

    @Test
    fun upload() {
        cli.run(
            "zk upload --conf-dir \"\${SOLR_DIST}/server/solr/configsets/sample_techproducts_configs\"" +
                " --conf-name techproducts2 -z localhost:\${ZK_PORT}",
        ).assertContains("Uploading").assertNotContains("ERROR")
        awaitTrue("config set techproducts2 to appear", seconds = 10) { configExists("techproducts2") }
    }

    @Test
    @DisabledOnOs(OS.WINDOWS, disabledReason = "Creating a symlink on Windows needs privileges a test cannot assume.")
    fun solr12429UploadFailsWithSymlink() {
        val configSet = File(testDir, "configset")
        File(Distribution.dir, "server/solr/configsets/sample_techproducts_configs").copyRecursively(configSet)
        val conf = File(configSet, "conf").toPath()
        Files.createSymbolicLink(conf.resolve("symlinked_stopwords.txt"), conf.resolve("stopwords.txt"))
        Files.createSymbolicLink(conf.resolve("language"), conf.resolve("lang"))

        cli.runFail("zk upload --conf-dir \"$configSet\" --conf-name techproducts_with_symlinks -z localhost:\${ZK_PORT}")
            .assertContains("Uploading")
            .assertContains("Not uploading symbolic link")
    }

    @Test
    fun uploadFailsWithAShellScript() {
        val configSet = File(testDir, "configset-with-script")
        File(Distribution.dir, "server/solr/configsets/_default").copyRecursively(configSet)
        File(configSet, "conf/run.sh").writeText("#!/bin/sh\necho hello\n")

        cli.runFail("zk upload --conf-dir \"$configSet\" --conf-name with_script -z localhost:\${ZK_PORT}")
            .assertContains("Not uploading file")
            .assertContains("forbidden mime type text/x-shellscript")
    }

    @Test
    fun download() {
        cli.run("zk download -z localhost:\${ZK_PORT} --conf-name _default --conf-dir \"\${TEST_DIR}/downconfig\"")
            .assertContains("Downloading")
            .assertNotContains("ERROR")
        assertTrue(File(testDir, "downconfig/conf/solrconfig.xml").isFile)
    }

    @Test
    fun zkCpGetsSolrHomeFromTheCommandLineOption() {
        write("afile.txt", "")
        cli.run("zk cp \${TEST_DIR}/afile.txt zk:/afile.txt -z localhost:\${ZK_PORT} --verbose --solr-home \"\${SOLR_HOME}\"")
            .assertContains("Using SolrHome: \${SOLR_HOME}")
            .assertNotContains("Failed to load solr.xml from ZK or SolrHome")
    }

    @Test
    fun envVarZkHostIsHonored() {
        cli.withEnv("SOLR_ZK_HOST" to "localhost:" + port("ZK_PORT"))
            .run("zk ls / --recursive")
            .assertContains("aliases.json")
            .assertNotContains("assuming solr url")
    }

    @Test
    fun clusterPropertiesAreSetAndRemoved() {
        cli.run("zk cluster --property maxCoresPerNode --value 10 -z localhost:\${ZK_PORT}")
        awaitTrue("the property to be set", seconds = 10) { http("/api/cluster/properties").contains("maxCoresPerNode") }
        cli.run("zk cluster --property maxCoresPerNode -z localhost:\${ZK_PORT}")
        awaitTrue("the property to be removed", seconds = 10) { !http("/api/cluster/properties").contains("maxCoresPerNode") }
    }
}
