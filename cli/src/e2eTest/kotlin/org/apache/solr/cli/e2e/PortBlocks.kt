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
import java.io.IOException
import java.net.InetAddress
import java.net.ServerSocket
import java.nio.channels.FileChannel
import java.nio.channels.FileLock
import java.nio.channels.OverlappingFileLockException
import java.nio.file.StandardOpenOption

/**
 * Ports of one test class: three Solr nodes, the embedded ZooKeeper (Solr port + 1000) and the stop
 * ports (Solr port - 1000).
 */
class PortBlock internal constructor(val index: Int, val solrPort: Int, internal val lock: FileLock) {
    val solrPort2 get() = solrPort + 1
    val solrPort3 get() = solrPort + 2
    val zkPort get() = solrPort + 1000
    val allPorts: List<Int> get() = (0..2).flatMap { listOf(solrPort + it, solrPort + it - 1000) } + zkPort
}

/**
 * Hands out disjoint [PortBlock]s, also across the test JVMs that run at the same time: a block is
 * claimed with a file lock and has to be free on the machine.
 */
object PortBlocks {

    private const val FIRST_PORT = 20_000
    private const val BLOCK_SIZE = 10
    private const val BLOCKS = 200

    private val dir = File(System.getProperty("solr.cli.e2e.ports") ?: File(System.getProperty("java.io.tmpdir"), "solr-cli-e2e-ports").path)

    @Synchronized
    fun acquire(): PortBlock {
        dir.mkdirs()
        for (index in 0 until BLOCKS) {
            val lock = tryLock(index) ?: continue
            val block = PortBlock(index, FIRST_PORT + index * BLOCK_SIZE, lock)
            if (block.allPorts.all(::isFree)) return block
            lock.release()
            lock.channel().close()
        }
        throw IllegalStateException("No free port block for the end-to-end tests")
    }

    @Synchronized
    fun release(block: PortBlock) {
        block.lock.release()
        block.lock.channel().close()
    }

    private fun tryLock(index: Int): FileLock? {
        val channel = FileChannel.open(File(dir, "block-$index.lock").toPath(), StandardOpenOption.CREATE, StandardOpenOption.WRITE)
        return try {
            channel.tryLock() ?: run { channel.close(); null }
        } catch (_: OverlappingFileLockException) {
            channel.close()
            null
        }
    }

    /** Whether nothing listens on [port] on this machine. */
    fun isFree(port: Int): Boolean = try {
        ServerSocket(port, 1, InetAddress.getByName("127.0.0.1")).use { true }
    } catch (_: IOException) {
        false
    }
}
