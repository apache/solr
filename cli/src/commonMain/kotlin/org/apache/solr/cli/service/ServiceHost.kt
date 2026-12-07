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

package org.apache.solr.cli.service

/**
 * What `service install` and `service uninstall` do to a Linux host with systemd: files, users,
 * ownership and permissions, and `systemctl`. Modes are written as `rwxr-xr-x`.
 */
interface ServiceHost {
    fun exists(path: String): Boolean
    fun isDirectory(path: String): Boolean
    fun isSymlink(path: String): Boolean
    fun createDirectories(path: String)

    /** Deletes the file or symbolic link at [path]. */
    fun delete(path: String)
    fun createSymlink(link: String, target: String)
    fun copy(from: String, to: String)
    fun write(path: String, text: String)
    fun read(path: String): String
    fun userExists(user: String): Boolean

    /** Creates the system user [user] with its own group and the home directory [home]. */
    fun createSystemUser(user: String, home: String)

    /** Extracts the gzipped tar [archive] into the directory [dir]. */
    fun extractTarGz(archive: String, dir: String)

    /** Sets the owner of [path], and of everything below it if [recursive]; a `null` [group] is the group named like the user, if there is one. */
    fun chown(path: String, user: String, group: String?, recursive: Boolean)

    /** Sets the mode of [path] and everything below it: [dirMode] for directories, [fileMode] for files. */
    fun chmod(path: String, dirMode: String, fileMode: String)

    /** Runs `systemctl` with [args]; fails if it does. */
    fun systemctl(vararg args: String)
}
