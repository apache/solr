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

import kotlin.test.Test
import kotlin.test.assertTrue
import org.junit.jupiter.api.BeforeAll

/**
 * Port of the CATS `PostTest`, against one node for the class. The argument with a newline runs on
 * every platform, as no shell is involved.
 */
class PostE2ETest : SolrCliTestBase() {

    private val docs = "\${SOLR_DIST}/example/exampledocs"

    @BeforeAll
    fun startSolr() {
        classCli.run("start")
    }

    private fun numFound(collection: String, query: String = "*:*") =
        Regex("\"numFound\":(\\d+)").find(http("/solr/$collection/select?q=$query"))?.groupValues?.get(1)?.toInt()

    @Test
    fun checkHelpCommand() {
        cli.runFail("post").assertContains("--name")
        cli.run("post -h").assertContains("Usage: solr post").assertNotContains("ERROR")
        cli.run("post --help").assertContains("Usage: solr post").assertNotContains("ERROR")
    }

    @Test
    fun basicPostWithATypeSpecified() {
        cli.run("create -c monitors").assertContains("Created collection 'monitors'")
        cli.run("post --type application/xml --solr-url http://localhost:\${SOLR_PORT} -c monitors \"$docs/monitor.xml\"")
            .assertContains("1 files indexed.")
            .assertNotContains("ERROR")
    }

    @Test
    fun basicPostWithCollectionInsteadOfUrlParameter() {
        cli.run("create -c monitors_c_param")
        cli.run("post --type application/xml -c monitors_c_param \"$docs/monitor.xml\"")
            .assertContains("1 files indexed.")
            .assertNotContains("ERROR")
    }

    @Test
    fun basicPostWithShortSolrConnectionFormAndCollection() {
        cli.run("create -c monitors_s_param")
        cli.run("post --type application/xml -c monitors_s_param -s http://localhost:\${SOLR_PORT} \"$docs/monitor.xml\"")
            .assertContains("1 files indexed.")
            .assertNotContains("ERROR")
    }

    @Test
    fun basicPostWithoutATypeSpecified() {
        cli.run("create -c monitors_no_type")
        cli.run("post --solr-url http://localhost:\${SOLR_PORT} -c monitors_no_type \"$docs/monitor.xml\"")
            .assertContains("1 files indexed.")
        assertTrue(numFound("monitors_no_type") == 1)

        cli.run("create -c books_no_type")
        cli.run("post --solr-url http://localhost:\${SOLR_PORT} -c books_no_type \"$docs/books.json\"")
            .assertContains("1 files indexed.")
        assertTrue(numFound("books_no_type") == 4)

        cli.run("create -c books_csv_no_type")
        cli.run("post --solr-url http://localhost:\${SOLR_PORT} -c books_csv_no_type \"$docs/books.csv\"")
            .assertContains("1 files indexed.")
        assertTrue(numFound("books_csv_no_type") == 10)
    }

    @Test
    fun crawlingADirectoryAsADryRun() {
        cli.run("post --dry-run --file-types xml,json,csv --solr-url http://localhost:\${SOLR_PORT} -c foobar --skip-commit \"$docs\"")
            .assertContains("Dry run complete. 15 would have been indexed.")
            .assertNotContains("15 files indexed.")
            .assertNotContains("ERROR")
    }

    @Test
    fun crawlingADirectory() {
        cli.run("create -c mixed_content")
        cli.run("post --file-types xml,json,csv --solr-url http://localhost:\${SOLR_PORT} -c mixed_content \"$docs\"")
            .assertContains("15 files indexed.")
            .assertNotContains("ERROR")
        assertTrue(numFound("mixed_content") == 45)
    }

    @Test
    fun aGlobPostsTheMatchingFiles() {
        cli.run("create -c globbed")
        cli.run("post -c globbed \"$docs/mon*.xml\"").assertContains("3 files indexed.")
    }

    @Test
    fun skipCommitAndOptimize() {
        cli.run("create -c monitors2").assertContains("Created collection 'monitors2'")
        cli.run("post --solr-url http://localhost:\${SOLR_PORT} -c monitors2 --type application/xml --skip-commit --optimize \"$docs/monitor.xml\"")
            .assertContains("1 files indexed.")
            .assertNotContains("COMMITting Solr index")
            .assertContains("Performing an OPTIMIZE")
            .assertNotContains("ERROR")
    }

    @Test
    fun argsMode() {
        cli.run("create -c test_args").assertContains("Created collection 'test_args'")
        val post = listOf("post", "--solr-url", "http://localhost:\${SOLR_PORT}", "-c", "test_args", "--mode", "args")
        cli.run(post + listOf("--type", "application/xml", "--verbose", "<delete><query>*:*</query></delete>"))
            .assertContains("<int name=\"status\">0</int>")
        cli.run(post + listOf("--verbose", "{'delete': {'query': '*:*'}}")).assertContains("\"status\":0")
        cli.run(post + listOf("{'delete': {'query': '*:*'}}")).assertNotContains("\"status\":0")
    }

    @Test
    fun verboseEchoesTheSolrResponse() {
        cli.run("create -c monitors_verbose")
        cli.run("post --verbose --type application/xml --solr-url http://localhost:\${SOLR_PORT} -c monitors_verbose \"$docs/monitor.xml\"")
            .assertContains("1 files indexed.")
            .assertContains("<lst name=\"responseHeader\">")
            .assertNotContains("ERROR")
    }

    @Test
    fun argsModeWithACsvBodyContainingANewline() {
        cli.run("create -c test_args_csv")
        cli.run(
            listOf(
                "post", "--solr-url", "http://localhost:\${SOLR_PORT}", "-c", "test_args_csv", "--mode", "args",
                "--type", "text/csv", "--verbose", "id,value\nROW1,0.47",
            ),
        ).assertContains("\"status\":0")
        assertTrue(numFound("test_args_csv", "id:ROW1") == 1)
    }

    @Test
    fun stdinMode() {
        cli.run("create -c test_stdin").assertContains("Created collection 'test_stdin'")
        cli.runWithStdin(
            "{'commit': {}}",
            "post --solr-url http://localhost:\${SOLR_PORT} -c test_stdin --mode stdin --type application/json --verbose",
        ).assertContains("\"status\":0")
    }

    @Test
    fun aRefusedDocumentFailsThePost() {
        cli.run("create -c refused")
        cli.runFail("post -c refused --mode args --type application/xml \"<add><doc><field name='id'>1</field>\"")
            .assertContains("WARNING: Solr returned HTTP 400")
    }
}
