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

package org.apache.solr.cli.start

import kotlinx.io.buffered
import kotlinx.io.files.Path
import kotlinx.io.files.SystemFileSystem
import kotlinx.io.readString

/** What the CLI needs to know about the `solr.xml` of a Solr home. */
internal class SolrXmlInfo(val present: Boolean, val sharedLib: String?)

/** Reads the few facts the CLI needs from `solr.xml`, without loading Solr's configuration classes. */
internal object SolrXmlReader {

    private val sharedLib = Regex("""<str\s+name\s*=\s*"sharedLib"\s*>([^<]*)</str>""")

    fun read(solrHome: Path): SolrXmlInfo {
        val file = Path(solrHome, "solr.xml")
        if (!SystemFileSystem.exists(file)) return SolrXmlInfo(present = false, sharedLib = null)
        val text = SystemFileSystem.source(file).buffered().use { it.readString() }
        return SolrXmlInfo(present = true, sharedLib = sharedLib.find(text)?.groupValues?.get(1)?.trim()?.ifEmpty { null })
    }
}
