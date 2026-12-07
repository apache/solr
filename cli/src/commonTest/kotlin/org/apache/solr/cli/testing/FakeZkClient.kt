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

package org.apache.solr.cli.testing

import org.apache.solr.cli.zk.ZkClient
import org.apache.solr.cli.zk.ZkException
import org.apache.solr.cli.zk.ZkTarget

/** A [ZkClient] that records its operations; [nodes] holds the znodes' data by path. */
class FakeZkClient : ZkClient {

    /** Operations in order, such as `cp /a.txt -> zk:/a.txt recursive=false`. */
    val operations = mutableListOf<String>()

    val nodes = mutableMapOf<String, String>()

    /** Makes every operation fail with this message. */
    var failWith: String? = null

    var closed = false

    private fun record(operation: String) {
        operations += operation
        failWith?.let { throw ZkException(it) }
    }

    override suspend fun ls(path: String, recursive: Boolean): String {
        record("ls $path recursive=$recursive")
        return children(path).joinToString("\n", prefix = "$path\n") { " $it" }
    }

    override suspend fun children(path: String): List<String> {
        val prefix = path.trimEnd('/') + "/"
        return nodes.keys.filter { it.startsWith(prefix) }.map { it.removePrefix(prefix).substringBefore('/') }.distinct().sorted()
    }

    override suspend fun data(path: String): ByteArray? = nodes[path]?.encodeToByteArray()

    override suspend fun write(path: String, data: ByteArray) {
        record("write $path")
        nodes[path] = data.decodeToString()
    }

    override suspend fun uploadConfig(dir: String, name: String) = record("upload $dir as $name")

    override suspend fun downloadConfig(name: String, dir: String) = record("download $name to $dir")

    override suspend fun cp(src: ZkTarget, dst: ZkTarget, recursive: Boolean) =
        record("cp ${src.describe()} -> ${dst.describe()} recursive=$recursive")

    override suspend fun mv(src: String, dst: String) = record("mv $src -> $dst")

    override suspend fun rm(path: String, recursive: Boolean) = record("rm $path recursive=$recursive")

    override suspend fun mkroot(path: String, ignoreExisting: Boolean) = record("mkroot $path ignoreExisting=$ignoreExisting")

    override suspend fun updateAcls(path: String) = record("updateacls $path")

    override suspend fun setClusterProperty(name: String, value: String?) = record("cluster $name=$value")

    override fun close() {
        closed = true
    }

    private fun ZkTarget.describe() = if (isZk) "zk:$path" else path
}
