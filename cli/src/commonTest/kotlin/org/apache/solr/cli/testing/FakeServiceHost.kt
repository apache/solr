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

import org.apache.solr.cli.service.ServiceHost

/**
 * A [ServiceHost] over an in-memory file system. Extracting `<name>.tgz` creates the directory
 * `<name>` with `bin/solr` and `server/resources/log4j2.xml`. Every change is recorded in [ops].
 */
class FakeServiceHost : ServiceHost {

    val files = mutableMapOf<String, String>()
    val dirs = mutableSetOf("/", "/opt", "/etc", "/etc/systemd/system", "/var", "/tmp")
    val links = mutableMapOf<String, String>()
    val users = mutableSetOf("root")
    val ops = mutableListOf<String>()

    override fun exists(path: String) = path in files || path in dirs || path in links
    override fun isDirectory(path: String) = path in dirs
    override fun isSymlink(path: String) = path in links

    override fun createDirectories(path: String) {
        var current = ""
        path.split('/').filter { it.isNotEmpty() }.forEach {
            current += "/$it"
            dirs += current
        }
        ops += "mkdir $path"
    }

    override fun delete(path: String) {
        files.remove(path)
        links.remove(path)
        ops += "delete $path"
    }

    override fun createSymlink(link: String, target: String) {
        links[link] = target
        ops += "link $link -> $target"
    }

    override fun copy(from: String, to: String) {
        files[to] = checkNotNull(files[from]) { "no file $from" }
        ops += "copy $from $to"
    }

    override fun write(path: String, text: String) {
        files[path] = text
        ops += "write $path"
    }

    override fun read(path: String) = checkNotNull(files[path]) { "no file $path" }

    override fun userExists(user: String) = user in users

    override fun createSystemUser(user: String, home: String) {
        users += user
        ops += "useradd $user $home"
    }

    override fun extractTarGz(archive: String, dir: String) {
        check(archive in files) { "no archive $archive" }
        val root = "$dir/" + archive.substringAfterLast('/').removeSuffix(".tgz")
        dirs += listOf(root, "$root/bin", "$root/server", "$root/server/resources")
        files["$root/bin/solr"] = "#!/bin/sh"
        files["$root/server/resources/log4j2.xml"] = "<Configuration/>"
        ops += "extract $archive $dir"
    }

    override fun chown(path: String, user: String, group: String?, recursive: Boolean) {
        ops += "chown $path $user:${group.orEmpty()}" + if (recursive) " -R" else ""
    }

    override fun chmod(path: String, dirMode: String, fileMode: String) {
        ops += "chmod $path $dirMode $fileMode"
    }

    override fun systemctl(vararg args: String) {
        ops += "systemctl " + args.joinToString(" ")
    }

    /** The systemctl calls, without the prefix. */
    val systemctlCalls get() = ops.filter { it.startsWith("systemctl ") }.map { it.removePrefix("systemctl ") }
}
