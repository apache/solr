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

import java.nio.file.Files
import java.nio.file.LinkOption
import java.nio.file.Path
import java.nio.file.StandardCopyOption
import java.util.concurrent.TimeUnit
import kotlin.io.path.readText
import kotlin.io.path.writeText

/** The [LaunchdHost] of macOS: files through `java.nio`, agents through `launchctl`, run directly. */
internal class JvmLaunchdHost : LaunchdHost {

    override val homeDir: String = System.getProperty("user.home")

    // the owner of the home directory is the user, without running a program to ask
    override val uid: Long get() = (Files.getAttribute(Path.of(homeDir), "unix:uid") as Number).toLong()

    override fun exists(path: String) = Files.exists(Path.of(path), LinkOption.NOFOLLOW_LINKS)

    override fun createDirectories(path: String) {
        Files.createDirectories(Path.of(path))
    }

    override fun write(path: String, text: String) = Path.of(path).writeText(text)

    override fun read(path: String) = Path.of(path).readText()

    override fun copy(from: String, to: String) {
        Files.copy(Path.of(from), Path.of(to), StandardCopyOption.REPLACE_EXISTING)
    }

    override fun delete(path: String) {
        Files.deleteIfExists(Path.of(path))
    }

    override fun launchctl(vararg args: String): Pair<Boolean, String> {
        val process = ProcessBuilder("launchctl", *args).redirectErrorStream(true).start()
        process.outputStream.close()
        val output = process.inputStream.bufferedReader().use { it.readText() }.trim()
        if (!process.waitFor(2, TimeUnit.MINUTES)) {
            process.destroyForcibly()
            return false to "launchctl did not finish"
        }
        return (process.exitValue() == 0) to output
    }
}
