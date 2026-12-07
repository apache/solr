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

package org.apache.solr.cli.post

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNull

class LogRecordReaderTest {

    private fun records(vararg lines: String): List<Map<String, Any>> {
        val iterator = lines.iterator()
        val reader = LogRecordReader { if (iterator.hasNext()) iterator.next() else null }
        return generateSequence { reader.readRecord() }.toList()
    }

    private val core = "[c:films s:shard1 r:core_node2 x:films_shard1_replica_n1 t:null-34]"

    @Test
    fun aQueryLine() {
        val record = records(
            "2026-12-07 10:00:00.123 INFO  (qtp1-12-null-34) $core o.a.s.c.S.Request webapp=/solr path=/select " +
                "params={q=title:solr+cloud&rows=10&wt=json&shards.purpose=4&isShard=true} hits=45 status=0 QTime=3",
        ).single()
        assertEquals("query", record["type_s"])
        assertEquals("2026-12-07T10:00:00.123Z", record["date_dt"])
        assertEquals("2026-12-07T10:00:00Z", record["time_minute_s"])
        assertEquals("2026-12-07T10:00:00Z", record["time_ten_second_s"])
        assertEquals("3", record["qtime_i"])
        assertEquals("0", record["status_s"])
        assertEquals("/select", record["path_s"])
        assertEquals("45", record["hits_l"])
        assertEquals("q=title:solr+cloud&rows=10&wt=json&shards.purpose=4&isShard=true", record["params_t"])
        assertEquals("title:solr cloud", record["q_s"])
        assertEquals("title:solr cloud", record["q_t"])
        assertEquals("10", record["rows_i"])
        assertEquals("json", record["wt_s"])
        assertEquals("true", record["isShard_s"])
        assertEquals(listOf("GET_TOP_IDS"), record["purpose_ss"])
        assertEquals("true", record["distrib_s"])
        assertEquals("false", record["shards_s"])
        assertEquals("false", record["ids_s"])
        assertEquals("films", record["collection_s"])
        assertEquals("films_shard1_replica_n1", record["core_s"])
        assertEquals("shard1", record["shard_s"])
        assertEquals("core_node2", record["replica_s"])
        assertFalse("node_s" in record)
    }

    @Test
    fun requestTypesFollowThePath() {
        fun type(path: String, params: String = "q=*:*") =
            records("2026-12-07 10:00:00.123 INFO  (q) $core o.a.s.c.S.Request path=$path params={$params} status=0 QTime=1")
                .single()["type_s"]
        assertEquals("admin", type("/admin/ping"))
        assertEquals("replication", type("/x", "command=details&qt=/replication"))
        assertEquals("get", type("/get", "ids=1"))
    }

    @Test
    fun updateLines() {
        fun type(params: String) =
            records("2026-12-07 10:00:01.000 INFO  (q) $core o.a.s.u.p.LogUpdateProcessorFactory path=/update params={} $params 0 12")
                .single()["type_s"]
        assertEquals("deleteByQuery", type("{deleteByQuery=*:*}"))
        assertEquals("delete", type("{delete=[1]}"))
        assertEquals("commit", type("{commit=true}"))
        assertEquals("update", type("{add=[1]}"))
    }

    @Test
    fun aNewSearcher() {
        val record = records("2026-12-07 10:00:02.000 INFO  (searcherExecutor-1) $core o.a.s.c.SolrCore Registered new searcher autowarm").single()
        assertEquals("newSearcher", record["type_s"])
        assertEquals("films_shard1_replica_n1", record["core_s"])
    }

    @Test
    fun anErrorTakesItsStackTraceAndTheNextLineIsARecordOfItsOwn() {
        val records = records(
            "2026-12-07 10:00:03.456 ERROR (qtp1-14) $core o.a.s.h.RequestHandlerBase Client exception => undefined field nope",
            "\tat org.apache.solr.Foo.bar(Foo.java:1)",
            "Caused by: java.lang.IllegalStateException: nope",
            "2026-12-07 10:00:04.000 INFO  (main) [] o.e.j.s.Server Started",
        )
        assertEquals(2, records.size)
        val error = records[0]
        assertEquals("error", error["type_s"])
        assertEquals("%html     at org.apache.solr.Foo.bar(Foo.java:1)<br/>Caused by: java.lang.IllegalStateException: nope<br/>", error["stack_t"])
        assertEquals("java.lang.IllegalStateException: nope", error["root_cause_t"])
        assertEquals("films", error["collection_s"])
        assertEquals("other", records[1]["type_s"])
        assertEquals("2026-12-07 10:00:04.000 INFO  (main) [] o.e.j.s.Server Started", records[1]["line_t"])
    }

    @Test
    fun anErrorWithoutTraceAtTheEnd() {
        val error = records("2026-12-07 10:00:03.456 ERROR (q) [] o.a.s.X boom").single()
        assertEquals("error", error["type_s"])
        assertFalse("stack_t" in error)
        assertFalse("root_cause_t" in error)
    }

    @Test
    fun aLineWithoutDate() {
        val record = records("just text").single()
        assertEquals("other", record["type_s"])
        assertNull(record["date_dt"])
    }

    @Test
    fun aQueryStringCannotSetTheLocationOrTheType() {
        val record = records(
            "2026-12-07 10:00:00.123 INFO  (q) [] o.a.s.c.S.Request path=/select " +
                "params={q=abc:evil+x:core+path=/update+ERROR+Registered+new+searcher} hits=0 status=0 QTime=1",
        ).single()
        assertEquals("query", record["type_s"])
        assertFalse("collection_s" in record)
        assertFalse("core_s" in record)
    }

    @Test
    fun onlyTheLevelMakesAnError() {
        val record = records("2026-12-07 10:00:00.123 WARN  (q) $core o.a.s.X message mentions an ERROR here").single()
        assertEquals("other", record["type_s"])
    }

    @Test
    fun theStackTraceIsEscapedForItsHtmlRendering() {
        val error = records(
            "2026-12-07 10:00:03.456 ERROR (q) [] o.a.s.X boom",
            "\tat <script>alert(\"x\", 'y')</script> & more",
        ).single()
        assertEquals("%html     at &lt;script&gt;alert(&quot;x&quot;, &#39;y&#39;)&lt;/script&gt; &amp; more<br/>", error["stack_t"])
    }

    @Test
    fun aMalformedEscapeKeepsTheRawValue() {
        val record = records(
            "2026-12-07 10:00:00.123 INFO  (q) $core o.a.s.c.S.Request path=/select params={q=%zz&rows=1%} status=0 QTime=1",
        ).single()
        assertEquals("%zz", record["q_s"])
        assertEquals("1%", record["rows_i"])
    }

    @Test
    fun purposesAreDecodedFromTheBits() {
        assertEquals(listOf("PRIVATE", "GET_TOP_IDS", "GET_FIELDS"), requestPurposeNames(0x01 or 0x04 or 0x40))
        assertEquals(listOf("Unknown"), requestPurposeNames(0x02))
    }
}
