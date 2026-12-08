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
import java.util.zip.GZIPInputStream
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/**
 * Port of the CATS `ExportTest`. Every export names its output below the test directory, as the CLI
 * runs in the test JVM, whose working directory is the build's. The user-managed test deletes its
 * core again: the class shares one Solr home.
 */
class ExportE2ETest : SolrCliTestBase() {

    private val out get() = File(testDir, "out")

    private fun numFound(collection: String) =
        Regex("\"numFound\":(\\d+)").find(http("/solr/$collection/select?q=*:*&rows=0"))?.groupValues?.get(1)?.toInt()

    private fun export(vararg args: String) =
        cli.run(listOf("export", "--solr-url", "http://localhost:\${SOLR_PORT}", "-c", "techproducts", "--query", "*:* -id:test") + args)

    @Test
    fun checkExportCommand() {
        cli.run("start")
        cli.run("create -c techproducts --conf-dir sample_techproducts_configs")
        cli.run("post --type application/xml --file-types xml -c techproducts \"\${SOLR_DIST}/example/exampledocs\"")
            .assertNotContains("ERROR")
        out.mkdirs()

        export("--output", File(out, "output").path).assertContains("Export complete")
        assertTrue(File(out, "output.json").exists())

        export("--output", out.path)
        assertTrue(File(out, "techproducts.json").exists())

        export("--format", "javabin", "--output", out.path)
        assertTrue(File(out, "techproducts.javabin").exists())

        File(out, "output.json").delete()
        export("--output", File(out, "output.json").path)
        assertTrue(File(out, "output.json").exists())

        export("--format", "jsonl", "--output", File(out, "output").path)
        assertTrue(File(out, "output.jsonl").exists())

        export("--limit", "10", "--compress", "--format", "jsonl", "--output", File(out, "output").path)
            .assertContains("Total Docs exported: 10")
        val lines = GZIPInputStream(File(out, "output.jsonl.gz").inputStream()).bufferedReader().readLines()
        assertEquals(10, lines.count { it.startsWith("{") })

        // The JavaBin file is what Solr's update handler reads: post it back into a new collection.
        // Only source fields, as copyField targets such as manu_exact would be copied twice.
        export("--format", "javabin", "--fields", "id,name,price,inStock", "--limit", "-1", "--output", File(out, "copy").path)
        cli.run("create -c techproducts_copy --conf-dir sample_techproducts_configs")
        cli.run(listOf("post", "-c", "techproducts_copy", "--type", "application/javabin", File(out, "copy.javabin").path))
            .assertContains("1 files indexed.")
        assertEquals(numFound("techproducts"), numFound("techproducts_copy"))
        assertEquals(
            http("/solr/techproducts/select?q=id:SP2514N&fl=id,name,price,inStock&wt=json").substringAfter("\"docs\":"),
            http("/solr/techproducts_copy/select?q=id:SP2514N&fl=id,name,price,inStock&wt=json").substringAfter("\"docs\":"),
        )

        // A jsonl export posts back as NDJSON, one document per line.
        export("--format", "jsonl", "--fields", "id,name,price,inStock", "--limit", "-1", "--output", File(out, "lines").path)
        cli.run("create -c techproducts_lines --conf-dir sample_techproducts_configs")
        cli.run(listOf("post", "-c", "techproducts_lines", File(out, "lines.jsonl").path))
            .assertContains("POSTing file lines.jsonl (application/x-ndjson) to [base]")
            .assertContains("1 files indexed.")
        assertEquals(numFound("techproducts"), numFound("techproducts_lines"))

        cli.run("delete -c techproducts_lines --delete-config")
        cli.run("delete -c techproducts_copy --delete-config")
        cli.run("delete -c techproducts --delete-config")
    }

    @Test
    fun exportFailsOnNonCloudMode() {
        cli.run("start --user-managed")
        cli.run("create -c COLL_NAME")
        cli.runFail("export --solr-url http://localhost:\${SOLR_PORT} -c COLL_NAME --output \"${File(testDir, "x").path}\"")
            .assertNotContains("Export complete")
            .assertContains("export needs SolrCloud")
        assertTrue(!File(testDir, "x.json").exists())
        cli.run("delete -c COLL_NAME")
    }
}
