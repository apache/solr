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

package org.apache.solr.cli.export

import java.io.ByteArrayInputStream
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull
import kotlinx.io.Buffer
import kotlinx.io.readByteArray
import kotlinx.serialization.json.jsonObject
import org.apache.solr.cli.utils.SolrJson
import org.apache.solr.common.SolrInputDocument
import org.apache.solr.common.util.JavaBinCodec
import org.apache.solr.common.util.NamedList

/** The JavaBin the export writes is read back by SolrJ, as Solr's update handler reads it. */
class JavaBinWriterTest {

    private val long = "x".repeat(40)

    private fun doc(json: String) = SolrJson.parseToJsonElement(json).jsonObject

    @Suppress("UNCHECKED_CAST")
    private fun readBack(vararg docs: String): List<SolrInputDocument> {
        val buffer = Buffer()
        JavaBinWriter(buffer).use { writer -> docs.forEach { writer.write(doc(it)) } }
        val list = JavaBinCodec().use { it.unmarshal(ByteArrayInputStream(buffer.readByteArray())) } as NamedList<Any>
        assertEquals(0, (list.get("params") as NamedList<*>).size())
        return list.get("docs") as List<SolrInputDocument>
    }

    @Test
    fun valuesKeepTheirTypes() {
        val doc = readBack(
            """{"id":"1","name":"Ελληνικά","long_s":"$long","price":1.5,"popularity":6,"big":1152921504606846976,
               "negative":-3,"zero":0,"fifteen":15,"inStock":true,"onSale":false,"none":null,"cat":["a","b"],"empty":""}""",
        ).single()
        assertEquals("1", doc.getFieldValue("id"))
        assertEquals("Ελληνικά", doc.getFieldValue("name"))
        assertEquals(long, doc.getFieldValue("long_s"))
        assertEquals(1.5, doc.getFieldValue("price"))
        assertEquals(6L, doc.getFieldValue("popularity"))
        assertEquals(1L shl 60, doc.getFieldValue("big"))
        assertEquals(-3L, doc.getFieldValue("negative"))
        assertEquals(0L, doc.getFieldValue("zero"))
        assertEquals(15L, doc.getFieldValue("fifteen"))
        assertEquals(true, doc.getFieldValue("inStock"))
        assertEquals(false, doc.getFieldValue("onSale"))
        assertNull(doc.getFieldValue("none"))
        assertEquals(listOf("a", "b"), doc.getFieldValues("cat").toList())
        assertEquals("", doc.getFieldValue("empty"))
    }

    @Test
    fun fieldNamesRepeatAcrossDocumentsAndVersionAndRootAreLeftOut() {
        val docs = readBack(
            """{"id":"1","title":"a","_version_":1,"_root_":"1"}""",
            """{"id":"2","title":"b"}""",
            """{"id":"3","title":"c"}""",
        )
        assertEquals(listOf("1", "2", "3"), docs.map { it.getFieldValue("id") })
        assertEquals(listOf("b", "c"), docs.drop(1).map { it.getFieldValue("title") })
        assertEquals(setOf("id", "title"), docs[0].fieldNames)
    }

    @Test
    fun noDocuments() {
        assertEquals(emptyList(), readBack())
    }
}
