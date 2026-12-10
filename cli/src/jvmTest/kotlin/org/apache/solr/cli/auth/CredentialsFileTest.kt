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

package org.apache.solr.cli.auth

import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.attribute.AclEntryType
import java.nio.file.attribute.AclFileAttributeView
import java.nio.file.attribute.PosixFileAttributeView
import java.nio.file.attribute.PosixFilePermissions
import kotlin.io.path.readText
import kotlin.io.path.writeText
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue
import kotlinx.coroutines.runBlocking
import org.apache.solr.cli.runCli
import org.apache.solr.cli.testing.FakePlatformServices
import org.junit.jupiter.api.Assumptions.assumeTrue

/** `auth enable` writes `basicAuth.conf`, which holds the password, readable by its owner only. */
class CredentialsFileTest {

  private val dir: Path = Files.createTempDirectory("solr-cli-credentials")

  @AfterTest
  fun cleanup() {
    dir.toFile().deleteRecursively()
  }

  private fun enable(): Int {
    val config = dir.resolve("solr.yaml").apply { writeText("") }
    return runBlocking {
      runCli(
        listOf("auth", "enable", "-u", "name:S3cr3t-Pa55", "-z", "zk1:2181"),
        env = mapOf("SOLR_CONFIG" to config.toString()),
        out = {},
        err = {},
        platform = FakePlatformServices(),
      )
    }
  }

  @Test
  fun aSymlinkInPlaceOfTheCredentialsFileIsRefused() {
    val target = dir.resolve("elsewhere.txt").apply { writeText("untouched") }
    val link = dir.resolve("basicAuth.conf")
    assumeTrue(runCatching { Files.createSymbolicLink(link, target) }.isSuccess, "cannot create symbolic links here")
    assertEquals(1, enable())
    assertEquals("untouched", target.readText())
    assertTrue(Files.isSymbolicLink(link))
  }

  @Test
  fun basicAuthConfIsReadableByItsOwnerOnly() {
    dir.resolve("basicAuth.conf").writeText("an older file")
    assertEquals(0, enable())
    val file = dir.resolve("basicAuth.conf")
    assertEquals("httpBasicAuthUser=name\nhttpBasicAuthPassword=S3cr3t-Pa55", file.readText())
    val posix = Files.getFileAttributeView(file, PosixFileAttributeView::class.java)
    if (posix != null) {
      assertEquals("rw-------", PosixFilePermissions.toString(posix.readAttributes().permissions()))
    } else {
      val acl = Files.getFileAttributeView(file, AclFileAttributeView::class.java)
      // the user, not the owner: Windows makes the Administrators group the owner of an admin's files
      val user = file.fileSystem.userPrincipalLookupService.lookupPrincipalByName(System.getProperty("user.name"))
      assertEquals(listOf(user), acl.acl.filter { it.type() == AclEntryType.ALLOW }.map { it.principal() }.distinct())
    }
  }
}
