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

package org.apache.solr.cli.commands

import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertTrue
import kotlinx.coroutines.runBlocking
import org.apache.solr.cli.runCli
import org.apache.solr.cli.testing.FakePlatformServices

class AuthUserCommandTest {

    private val platform = FakePlatformServices()
    private val solr = "http://h:8983/solr"
    private var credentials = """{"solr":"hash","alice":"hash"}"""
    private var userRoles = """{"solr":["superadmin","admin"],"alice":["search"]}"""

    init {
        platform.answer = { call ->
            when {
                call.method == "GET" && call.url.endsWith("/admin/authentication") ->
                    """{"authentication":{"class":"solr.BasicAuthPlugin","credentials":$credentials}}"""
                call.method == "GET" && call.url.endsWith("/admin/authorization") ->
                    """{"authorization":{"class":"solr.RuleBasedAuthorizationPlugin","user-role":$userRoles}}"""
                else -> "{}"
            }
        }
    }

    private fun auth(vararg args: String): Triple<Int, String, String> = runBlocking {
        val out = StringBuilder()
        val err = StringBuilder()
        val code = runCli(listOf("auth") + args + listOf("-s", solr, "-u", "solr:SolrRocks"), env = emptyMap(), out = { out.append(it) }, err = { err.append(it) }, platform = platform)
        Triple(code, out.toString(), err.toString())
    }

    private fun posts() = platform.calls.filter { it.method == "POST" }.map { it.url.substringAfterLast('/') + " " + it.body }

    @Test
    fun addAsksForThePasswordTwiceAndSetsTheRoles() {
        platform.interactive = true
        platform.passwords += listOf("pw", "pw")
        val (code, out, err) = auth("user", "add", "bob", "--role", "search,index")
        assertEquals(0, code, out + err)
        assertEquals(
            listOf("""authentication {"set-user":{"bob":"pw"}}""", """authorization {"set-user-role":{"bob":["search","index"]}}"""),
            posts(),
        )
        assertContains(out, "Added the user bob with the roles search, index.")
    }

    @Test
    fun addReadsThePasswordFromStandardInput() {
        platform.stdin = "secret\n".encodeToByteArray()
        assertEquals(0, auth("user", "add", "bob", "--password-stdin").first)
        assertEquals(listOf("""authentication {"set-user":{"bob":"secret"}}"""), posts())
    }

    @Test
    fun differentPasswordsChangeNothing() {
        platform.passwords += listOf("pw", "other")
        val (code, _, err) = auth("user", "add", "bob")
        assertEquals(1, code)
        assertContains(err, "The passwords differ; nothing was changed.")
        assertEquals(emptyList(), posts())
    }

    @Test
    fun anExistingUserIsNotAddedAgain() {
        val (code, _, err) = auth("user", "add", "alice")
        assertEquals(1, code)
        assertContains(err, "The user alice exists")
    }

    @Test
    fun passwdChangesThePasswordOfAnExistingUser() {
        platform.passwords += listOf("new", "new")
        assertEquals(0, auth("user", "passwd", "alice").first)
        assertEquals(listOf("""authentication {"set-user":{"alice":"new"}}"""), posts())
        assertEquals(1, auth("user", "passwd", "nobody").first)
    }

    @Test
    fun removeDropsTheUserAndItsRoles() {
        val (code, out, err) = auth("user", "remove", "alice")
        assertEquals(0, code, out + err)
        assertEquals(
            listOf("""authorization {"set-user-role":{"alice":null}}""", """authentication {"delete-user":["alice"]}"""),
            posts(),
        )
    }

    @Test
    fun theLastUserIsKept() {
        credentials = """{"solr":"hash"}"""
        val (code, _, err) = auth("user", "remove", "solr")
        assertEquals(1, code)
        assertContains(err, "solr is the only user")
    }

    @Test
    fun listShowsTheUsersWithTheirRoles() {
        val (code, out, _) = auth("user", "list")
        assertEquals(0, code)
        assertEquals(listOf("alice  (search)", "solr  (superadmin, admin)"), out.trim().lines())
    }

    @Test
    fun grantAndRevokeChangeTheRoles() {
        assertEquals(0, auth("role", "grant", "alice", "index", "search").first)
        assertEquals(0, auth("role", "revoke", "alice", "search").first)
        assertEquals(
            listOf("""authorization {"set-user-role":{"alice":["search","index"]}}""", """authorization {"set-user-role":{"alice":null}}"""),
            posts(),
        )
        val (_, out, _) = auth("role", "grant", "alice", "search")
        assertTrue("nothing changed" in out, out)
    }

    @Test
    fun withoutAuthenticationTheUserIsToldToEnableIt() {
        platform.answer = { "{}" }
        val (code, _, err) = auth("user", "list")
        assertEquals(1, code)
        assertContains(err, "Solr has no authentication plugin; enable authentication with 'bin/solr auth enable' first.")
    }
}
