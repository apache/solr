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

import com.github.ajalt.clikt.core.CliktError
import java.nio.file.Files
import java.nio.file.LinkOption
import java.nio.file.Path
import java.nio.file.attribute.GroupPrincipal
import java.nio.file.attribute.PosixFileAttributeView
import java.nio.file.attribute.PosixFilePermissions
import java.nio.file.attribute.UserPrincipalNotFoundException
import java.util.concurrent.TimeUnit
import kotlin.io.path.readText
import kotlin.io.path.writeText

/**
 * The [ServiceHost] of a Linux host with systemd. Files are changed through `java.nio`, without
 * following symbolic links below the paths given; users and units through `useradd` and
 * `systemctl`, run directly, not through a shell.
 */
internal class JvmServiceHost : ServiceHost {

    private val lookup = Path.of("/").fileSystem.userPrincipalLookupService

    override fun exists(path: String) = Files.exists(Path.of(path), LinkOption.NOFOLLOW_LINKS)
    override fun isDirectory(path: String) = Files.isDirectory(Path.of(path))
    override fun isSymlink(path: String) = Files.isSymbolicLink(Path.of(path))

    override fun createDirectories(path: String) {
        Files.createDirectories(Path.of(path))
    }

    override fun delete(path: String) {
        Files.deleteIfExists(Path.of(path))
    }

    override fun createSymlink(link: String, target: String) {
        Files.createSymbolicLink(Path.of(link), Path.of(target))
    }

    override fun copy(from: String, to: String) {
        Files.copy(Path.of(from), Path.of(to), LinkOption.NOFOLLOW_LINKS)
    }

    override fun write(path: String, text: String) = Path.of(path).writeText(text)

    override fun read(path: String) = Path.of(path).readText()

    override fun userExists(user: String) = try {
        lookup.lookupPrincipalByName(user)
        true
    } catch (_: UserPrincipalNotFoundException) {
        false
    }

    override fun createSystemUser(user: String, home: String) =
        run("useradd", "--system", "--user-group", "--create-home", "--home-dir", home, "--shell", "/bin/bash", user)

    override fun extractTarGz(archive: String, dir: String) = TarGz.extract(Path.of(archive), Path.of(dir))

    override fun chown(path: String, user: String, group: String?, recursive: Boolean) {
        val owner = lookup.lookupPrincipalByName(user)
        val groupPrincipal: GroupPrincipal? = try {
            lookup.lookupPrincipalByGroupName(group ?: user)
        } catch (e: UserPrincipalNotFoundException) {
            if (group != null) throw e
            null
        }
        paths(Path.of(path), recursive).forEach { file ->
            val view = Files.getFileAttributeView(file, PosixFileAttributeView::class.java, LinkOption.NOFOLLOW_LINKS)
            view.setOwner(owner)
            groupPrincipal?.let(view::setGroup)
        }
    }

    override fun chmod(path: String, dirMode: String, fileMode: String) {
        val dirPermissions = PosixFilePermissions.fromString(dirMode)
        val filePermissions = PosixFilePermissions.fromString(fileMode)
        paths(Path.of(path), recursive = true).filterNot(Files::isSymbolicLink).forEach { file ->
            Files.setPosixFilePermissions(file, if (Files.isDirectory(file, LinkOption.NOFOLLOW_LINKS)) dirPermissions else filePermissions)
        }
    }

    override fun systemctl(vararg args: String) = run("systemctl", *args)

    /** [root] and, if [recursive], everything below it, without following symbolic links. */
    private fun paths(root: Path, recursive: Boolean): List<Path> =
        if (recursive) Files.walk(root).use { it.toList() } else listOf(root)

    private fun run(vararg command: String) {
        val process = ProcessBuilder(*command).redirectErrorStream(true).start()
        process.outputStream.close()
        val output = process.inputStream.bufferedReader().use { it.readText() }
        if (!process.waitFor(5, TimeUnit.MINUTES)) {
            process.destroyForcibly()
            throw CliktError("'${command.joinToString(" ")}' did not finish.")
        }
        if (process.exitValue() != 0) {
            throw CliktError("'${command.joinToString(" ")}' failed with exit code ${process.exitValue()}: ${output.trim()}")
        }
    }
}
