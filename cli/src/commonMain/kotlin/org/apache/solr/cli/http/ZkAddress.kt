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

package org.apache.solr.cli.http

/**
 * The address of a ZooKeeper ensemble in Solr's connection string syntax:
 * `host:port[,host:port...][/chroot]`.
 */
class ZkAddress(raw: String) {

    val hosts: List<String>

    /** Chroot path including the leading slash, or `null` if the ensemble root is used. */
    val chroot: String?

    init {
        val trimmed = raw.trim()
        val slash = trimmed.indexOf('/')
        val hostPart = if (slash < 0) trimmed else trimmed.substring(0, slash)
        hosts = hostPart.split(',').map { it.trim() }.filter { it.isNotEmpty() }
        require(hosts.isNotEmpty()) { "ZooKeeper address '$raw' names no host" }
        chroot = if (slash < 0) null else trimmed.substring(slash).trimEnd('/').takeIf { it.isNotEmpty() }
    }

    val connectionString: String get() = hosts.joinToString(",") + (chroot ?: "")

    override fun toString(): String = connectionString
}
