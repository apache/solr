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

import com.sun.net.httpserver.HttpServer
import java.io.ByteArrayOutputStream
import java.net.InetAddress
import java.net.InetSocketAddress
import java.security.KeyPairGenerator
import java.security.Signature
import java.util.Base64
import java.util.zip.ZipEntry
import java.util.zip.ZipOutputStream
import kotlin.test.Test
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll

/**
 * The `package` commands against one node with packages enabled and a package repository served
 * by a local HTTP server: one package, `hello`, whose jar is signed with the repository's key.
 */
class PackageE2ETest : SolrCliTestBase() {

    private val keys = KeyPairGenerator.getInstance("RSA").apply { initialize(2048) }.generateKeyPair()

    private val jar: ByteArray = ByteArrayOutputStream().also { bytes ->
        ZipOutputStream(bytes).use { zip ->
            zip.putNextEntry(ZipEntry("hello.txt"))
            zip.write("hello".toByteArray())
            zip.closeEntry()
        }
    }.toByteArray()

    private fun sign(data: ByteArray): String = Signature.getInstance("SHA1withRSA").run {
        initSign(keys.private)
        update(data)
        Base64.getEncoder().encodeToString(sign())
    }

    private val repository = """
        [{"name":"hello","description":"A greeting","versions":[
          {"version":"1.0.0","date":"2026-12-08","artifacts":[{"url":"hello-1.0.0.jar","sig":"${sign(jar)}"}],
           "manifest":{"version-constraint":">=9.0.0","plugins":[],"parameter-defaults":{}}}]},
         {"name":"forged","description":"Signed over other bytes","versions":[
          {"version":"1.0.0","artifacts":[{"url":"hello-1.0.0.jar","sig":"${sign("other".toByteArray())}"}],
           "manifest":{"plugins":[]}}]}]
    """.trimIndent()

    private lateinit var server: HttpServer

    @BeforeAll
    fun startSolrAndRepository() {
        server = HttpServer.create(InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0).apply {
            mapOf(
                "/repo/repository.json" to repository.toByteArray(),
                "/repo/publickey.der" to keys.public.encoded,
                "/repo/hello-1.0.0.jar" to jar,
            ).forEach { (path, body) ->
                createContext(path) { exchange ->
                    exchange.sendResponseHeaders(200, body.size.toLong())
                    exchange.responseBody.use { it.write(body) }
                }
            }
            start()
        }
        classCli.run("start -Dsolr.packages.enabled=true")
        classCli.run("package add-repo myrepo http://127.0.0.1:${server.address.port}/repo")
            .assertContains("Added repository: myrepo")
    }

    @AfterAll
    fun stopRepository() {
        server.stop(0)
    }

    @Test
    fun listAvailableAgainstLocalRepoFixture() {
        cli.run("package list-available")
            .assertContains("Available packages:")
            .assertContains("hello \t\tA greeting")
            .assertContains("\tVersion: 1.0.0")
    }

    @Test
    fun installListAndUninstallASignedPackage() {
        cli.run("package install hello:1.0.0")
            .assertContains("Package version registered successfully.")
            .assertContains("hello installed.")
        cli.run("package list-installed").assertContains("hello:1.0.0")
        cli.run("package list-deployed hello").assertContains("Package hello not deployed on any collection.")
        cli.runFail("package install hello:1.0.0").assertContains("already installed")
        cli.run("package uninstall hello:1.0.0").assertContains("Package uninstalled: hello:1.0.0")
        cli.run("package list-installed").assertNotContains("hello:1.0.0")
    }

    @Test
    fun anArtifactWithABadSignatureIsRefused() {
        cli.runFail("package install forged:1.0.0").assertContains("Signature does not match any public key")
        cli.run("package list-installed").assertNotContains("forged")
    }

    @Test
    fun aRepositoryNameIsAddedOnce() {
        cli.runFail("package add-repo myrepo http://127.0.0.1:${server.address.port}/repo").assertContains("exists already")
    }
}
