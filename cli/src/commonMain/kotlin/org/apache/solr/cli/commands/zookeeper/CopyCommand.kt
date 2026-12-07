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

package org.apache.solr.cli.commands.zookeeper

import com.github.ajalt.clikt.core.Context
import com.github.ajalt.clikt.parameters.arguments.argument
import com.github.ajalt.clikt.parameters.arguments.help
import com.github.ajalt.clikt.parameters.options.flag
import com.github.ajalt.clikt.parameters.options.help
import com.github.ajalt.clikt.parameters.options.option
import com.github.ajalt.clikt.parameters.types.int
import kotlinx.io.buffered
import kotlinx.io.files.Path
import kotlinx.io.files.SystemFileSystem
import kotlinx.io.readString
import org.apache.solr.cli.EchoUtils.debug
import org.apache.solr.cli.EchoUtils.info
import org.apache.solr.cli.settings.SettingKeys
import org.apache.solr.cli.settings.settingOption
import org.apache.solr.cli.zk.ZkException
import org.apache.solr.cli.zk.ZkTarget

/** Copies files between the local file system and ZooKeeper, or within ZooKeeper. */
internal class CopyCommand : ZkSubcommand("cp") {

    override fun help(context: Context) = "Copy files or directories to, from or within ZooKeeper."

    override fun helpEpilog(context: Context) =
        """
        |<source> and <destination> are local paths, optionally prefixed with 'file:', or znodes
        |prefixed with 'zk:'; at least one of them must be a znode. When <destination> ends with '/',
        |the last element of <source> is appended to it unless <source> also ends with '/'.
        |
        |Copy everything to a local directory:  solr zk cp -r zk:/ /some/dir -z localhost:2181
        |Restore it to ZooKeeper:                solr zk cp -r /some/dir/ zk:/ -z localhost:2181
        """.trimMargin()

    private val source by argument(name = "source").help("What to copy.")

    private val destination by argument(name = "destination").help("Where to copy it to.")

    private val recursive by option("-r", "--recursive").help("Copy directories and znodes with everything below them.").flag()

    private val solrHome by settingOption("--solr-home", key = SettingKeys.HOME, metavar = "dir")
        .help("Solr home whose solr.xml says from which size state.json is compressed.")

    private val compression by option("--compression", metavar = "bytes")
        .help("Compress state.json from this size in bytes on; -1 leaves it uncompressed. Overrides solr.xml.")
        .int()

    override suspend fun run() {
        val src = ZkTarget.parse(source)
        val dst = ZkTarget.parse(destination)
        if (!src.isZk && !dst.isZk) {
            throw ZkException("At least one of the source and destination must be prefixed with 'zk:'.")
        }
        val minBytes = if (dst.isZk) compressionMinBytes() else -1
        if (minBytes > -1) debug(verbose) { "Compression of state.json has been enabled" }
        withZk(minBytes) { zk, host ->
            info("Copying from '$source' to '$destination'. ZooKeeper at $host")
            zk.cp(src, dst, recursive)
        }
    }

    /** --compression, else minStateByteLenForCompression of the Solr home's solr.xml, else -1. */
    private fun compressionMinBytes(): Int {
        compression?.let { return it }
        val home = solrHome ?: return -1
        debug(verbose) { "Using SolrHome: $home" }
        val solrXml = Path(home, "solr.xml")
        if (!SystemFileSystem.exists(solrXml)) return -1
        val text = SystemFileSystem.source(solrXml).buffered().use { it.readString() }
        // A number, or a property reference with a default, such as ${minStateByteLenForCompression:-1}
        val value = Regex("""name="minStateByteLenForCompression">\s*([^<]+?)\s*<""").find(text)?.groupValues?.get(1) ?: return -1
        return (value.toIntOrNull() ?: Regex(""":(-?\d+)}$""").find(value)?.groupValues?.get(1)?.toInt()) ?: -1
    }
}
