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

import com.github.ajalt.clikt.core.CliktError

/**
 * The ZooKeeper operations of the `zk` commands. ZooKeeper paths are absolute (`/configs/films`),
 * local paths are plain file system paths. Every failure is a [ZkException].
 */
interface ZkClient : AutoCloseable {

    /** The listing of [path], as an indented tree when [recursive]. */
    suspend fun ls(path: String, recursive: Boolean): String

    /** Names of the children of [path]; none if it does not exist. */
    suspend fun children(path: String): List<String>

    /** The data of [path], `null` if it does not exist. */
    suspend fun data(path: String): ByteArray?

    /** Sets the data of [path], creating it and its parents if they do not exist. */
    suspend fun write(path: String, data: ByteArray)

    /** Uploads the configset in the local directory [dir] as `/configs/<name>`. */
    suspend fun uploadConfig(dir: String, name: String)

    /** Downloads the configset `/configs/<name>` into the local directory [dir]. */
    suspend fun downloadConfig(name: String, dir: String)

    /** Copies between the local file system and ZooKeeper, or within ZooKeeper. */
    suspend fun cp(src: ZkTarget, dst: ZkTarget, recursive: Boolean)

    /** Moves (renames) the znode [src] to [dst]. */
    suspend fun mv(src: String, dst: String)

    /** Removes [path]; one with children only when [recursive]. A [ReservedPaths] path is refused. */
    suspend fun rm(path: String, recursive: Boolean)

    /** Creates [path] and its parents without data; fails if it exists unless [ignoreExisting]. */
    suspend fun mkroot(path: String, ignoreExisting: Boolean)

    /** Sets the ACLs of [path] and everything below it from the configured ACL provider. */
    suspend fun updateAcls(path: String)

    /** Sets the cluster property [name] in `/clusterprops.json`, or removes it when [value] is `null`. */
    suspend fun setClusterProperty(name: String, value: String?)

    override fun close()
}

/** One side of a `zk cp`: a znode, or a local path. */
data class ZkTarget(val path: String, val isZk: Boolean) {
    companion object {
        /**
         * Parses `zk:/path` (a znode; `zk:path` means `/path`), `file:path` or a plain path (local).
         * The prefixes are case-insensitive.
         */
        fun parse(value: String): ZkTarget = when {
            value.startsWith("zk:", ignoreCase = true) -> ZkTarget(value.substring(3).let { if (it.startsWith('/')) it else "/$it" }, isZk = true)
            value.startsWith("file:", ignoreCase = true) -> ZkTarget(value.substring(5), isZk = false)
            else -> ZkTarget(value, isZk = false)
        }

        /** Parses a znode: `zk:` is optional, `file:` is refused. */
        fun znode(value: String, operation: String): String {
            if (value.startsWith("file:", ignoreCase = true)) {
                throw ZkException("$operation operates on znodes and 'file:' has been specified.")
            }
            return parse(if (value.startsWith("zk:", ignoreCase = true)) value else "zk:$value").path
        }
    }
}

/** Znodes that `zk rm` never removes: the root, and ZooKeeper's own tree. */
internal object ReservedPaths {
    fun isReserved(path: String): Boolean {
        val normalized = "/" + path.trim('/')
        return normalized == "/" || normalized == "/zookeeper" || normalized.startsWith("/zookeeper/")
    }
}

/** A failed ZooKeeper operation; prints as `Error: <message>`. */
class ZkException(message: String, cause: Exception? = null) : CliktError(message, cause)
