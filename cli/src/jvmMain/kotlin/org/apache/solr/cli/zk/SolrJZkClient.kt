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

package org.apache.solr.cli.zk

import java.nio.file.Files
import java.nio.file.Path
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import org.apache.solr.common.cloud.ClusterProperties
import org.apache.solr.common.cloud.SolrZkClient
import org.apache.solr.common.util.ZLibCompressor
import org.apache.zookeeper.KeeperException

/** [ZkClient] on top of SolrJ's [SolrZkClient]. */
internal class SolrJZkClient private constructor(private val client: SolrZkClient) : ZkClient {

    override suspend fun ls(path: String, recursive: Boolean): String = call { client.listZnode(path, recursive) }

    override suspend fun children(path: String): List<String> = call {
        if (client.exists(path)) client.getChildren(path, null) else emptyList()
    }

    override suspend fun data(path: String): ByteArray? = call {
        if (client.exists(path)) client.getData(path, null, null) ?: ByteArray(0) else null
    }

    override suspend fun write(path: String, data: ByteArray) = call {
        if (client.exists(path)) client.setData(path, data, -1) else client.makePath(path, data, true)
        Unit
    }

    override suspend fun uploadConfig(dir: String, name: String) = call { client.upConfig(Path.of(dir), name) }

    override suspend fun downloadConfig(name: String, dir: String) = call {
        // As bin/solr did: the files go to <dir>/conf unless dir already is a conf directory.
        val target = Path.of(dir).let { if (it.fileName?.toString() == "conf") it else it.resolve("conf") }
        Files.createDirectories(target)
        client.downConfig(name, target)
    }

    override suspend fun cp(src: ZkTarget, dst: ZkTarget, recursive: Boolean) = call {
        client.zkTransfer(src.path, src.isZk, dst.path, dst.isZk, recursive)
    }

    override suspend fun mv(src: String, dst: String) = call { client.moveZnode(src, dst) }

    override suspend fun rm(path: String, recursive: Boolean) {
        if (ReservedPaths.isReserved(path)) throw ZkException("You may not remove the ZooKeeper node '$path'!")
        call {
            if (!recursive && client.getChildren(path, null).isNotEmpty()) {
                throw ZkException("ZooKeeper node $path has children and recursive has NOT been specified.")
            }
            client.clean(path)
        }
    }

    override suspend fun mkroot(path: String, ignoreExisting: Boolean) = call { client.makePath(path, !ignoreExisting) }

    override suspend fun updateAcls(path: String) = call { client.updateACLs(path) }

    override suspend fun setClusterProperty(name: String, value: String?) = call {
        ClusterProperties(client).setClusterProperty(name, value)
    }

    override fun close() = client.close()

    private suspend fun <T> call(block: () -> T): T = withContext(Dispatchers.IO) {
        try {
            block()
        } catch (e: ZkException) {
            throw e
        } catch (e: KeeperException.NoNodeException) {
            throw ZkException("ZooKeeper node ${e.path} does not exist.", e)
        } catch (e: KeeperException.NodeExistsException) {
            throw ZkException("ZooKeeper node ${e.path} already exists.", e)
        } catch (e: Exception) {
            throw ZkException(e.message ?: e.toString(), e)
        }
    }

    companion object {

        /**
         * Connects to the ZooKeeper at [connectionString], waiting up to [timeoutMs]. State files
         * above [compressionMinBytes] are compressed; -1 leaves them uncompressed.
         */
        fun connect(
            connectionString: String,
            timeoutMs: Int,
            compressionMinBytes: Int = -1,
            credsAndAcls: List<String> = emptyList(),
        ): SolrJZkClient = try {
            SolrJZkClient(
                SolrZkClient.Builder()
                    .withUrl(connectionString)
                    .withTimeout(timeoutMs, TimeUnit.MILLISECONDS)
                    .withConnTimeOut(timeoutMs, TimeUnit.MILLISECONDS)
                    .withStateFileCompression(compressionMinBytes, ZLibCompressor())
                    .let(ZkCredentials(credsAndAcls)::applyTo)
                    .build(),
            )
        } catch (e: Exception) {
            val timeout = generateSequence<Throwable>(e) { it.cause }.firstOrNull { it is TimeoutException }
            if (timeout != null) {
                throw ZkException(
                    "ZooKeeper did not respond within the connection timeout. Check that ZooKeeper is running and " +
                        "reachable; if it is embedded in Solr, check that the Solr node hosting it is running. " +
                        "(${timeout.message})",
                    e,
                )
            }
            throw ZkException("Could not connect to ZooKeeper at $connectionString: ${e.message}", e)
        }
    }
}
