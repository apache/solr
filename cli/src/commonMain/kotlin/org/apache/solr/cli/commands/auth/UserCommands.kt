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

package org.apache.solr.cli.commands.auth

import com.github.ajalt.clikt.command.SuspendingCliktCommand
import com.github.ajalt.clikt.core.CliktError
import com.github.ajalt.clikt.core.Context
import com.github.ajalt.clikt.parameters.arguments.argument
import com.github.ajalt.clikt.parameters.arguments.help
import com.github.ajalt.clikt.parameters.arguments.multiple
import com.github.ajalt.clikt.parameters.groups.provideDelegate
import com.github.ajalt.clikt.parameters.options.flag
import com.github.ajalt.clikt.parameters.options.help
import com.github.ajalt.clikt.parameters.options.multiple
import com.github.ajalt.clikt.parameters.options.option
import com.github.ajalt.clikt.parameters.options.split
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.contentOrNull
import kotlinx.serialization.json.jsonObject
import org.apache.solr.cli.commands.CommandGroup
import org.apache.solr.cli.http.SolrHttpClient
import org.apache.solr.cli.options.ConnectionOptions
import org.apache.solr.cli.options.confirm
import org.apache.solr.cli.options.yesOption
import org.apache.solr.cli.platform.platform
import org.apache.solr.cli.utils.SolrJson

/** `solr auth user`: the users of basic authentication. */
internal class UserCommand : CommandGroup(name = "user") {
    override fun help(context: Context) = "Add, list and remove the users of basic authentication, and change their passwords."
}

/** `solr auth role`: the roles of the users. */
internal class RoleCommand : CommandGroup(name = "role") {
    override fun help(context: Context) = "Grant roles to users and revoke them, for the rule-based authorization plugin."
}

/** A command that edits Solr's security configuration through its security APIs. */
internal abstract class SecurityApiCommand(name: String) : SuspendingCliktCommand(name = name) {

    protected val connection by ConnectionOptions(this)

    /** Runs [block] with a client and the base URL of the Solr to change. */
    protected suspend fun <T> withSolr(block: suspend (client: SolrHttpClient, baseUrl: String) -> T): T {
        val baseUrl = connection.solrUrl()
        return connection.httpClient().use { block(it, baseUrl) }
    }

    /** Names of the users basic authentication knows. */
    protected suspend fun users(client: SolrHttpClient, baseUrl: String): Set<String> {
        val authentication = securityConfig(client, "$baseUrl/admin/authentication", "authentication")
        return (authentication["credentials"] as? JsonObject)?.keys.orEmpty()
    }

    /** The roles of each user of the rule-based authorization plugin. */
    protected suspend fun userRoles(client: SolrHttpClient, baseUrl: String): Map<String, List<String>> {
        val authorization = securityConfig(client, "$baseUrl/admin/authorization", "authorization")
        return (authorization["user-role"] as? JsonObject).orEmpty().mapValues { (_, roles) ->
            when (roles) {
                is JsonArray -> roles.mapNotNull { (it as? JsonPrimitive)?.contentOrNull }
                is JsonPrimitive -> listOfNotNull(roles.contentOrNull)
                else -> emptyList()
            }
        }
    }

    protected suspend fun command(client: SolrHttpClient, url: String, command: String, value: JsonElement) {
        client.post(url, buildJsonObject { put(command, value) }.toString())
    }

    protected suspend fun setRoles(client: SolrHttpClient, baseUrl: String, user: String, roles: List<String>) {
        val value = if (roles.isEmpty()) JsonNull else JsonArray(roles.map(::JsonPrimitive))
        command(client, "$baseUrl/admin/authorization", "set-user-role", buildJsonObject { put(user, value) })
    }

    /** Asks for a new password twice at a terminal. */
    protected fun newPassword(user: String): String {
        val platform = platform()
        val password = platform.readPassword("New password for $user: ")
            ?: throw CliktError("Cannot read a password without a terminal; give it on standard input with --password-stdin.")
        if (password.isEmpty()) throw CliktError("The password must not be empty.")
        if (platform.readPassword("Repeat the password: ") != password) throw CliktError("The passwords differ; nothing was changed.")
        return password
    }

    private suspend fun securityConfig(client: SolrHttpClient, url: String, section: String): JsonObject {
        val answer = SolrJson.parseToJsonElement(client.get(url).body).jsonObject
        return answer[section] as? JsonObject
            ?: throw CliktError("Solr has no $section plugin; enable authentication with 'bin/solr auth enable' first.")
    }
}

/** `--password-stdin` and reading the password from it or the terminal. */
internal abstract class PasswordCommand(name: String) : SecurityApiCommand(name) {

    private val passwordStdin by option("--password-stdin")
        .help("Read the password from the first line of standard input instead of asking for it, for scripts.")
        .flag()

    protected suspend fun password(user: String): String {
        if (!passwordStdin) return newPassword(user)
        val password = platform().readStdin().decodeToString().lineSequence().firstOrNull().orEmpty()
        if (password.isEmpty()) throw CliktError("Standard input has no password.")
        return password
    }
}

internal class UserAddCommand : PasswordCommand(name = "add") {

    override fun help(context: Context) = "Add a user to basic authentication, with roles if given; asks for the password."

    private val user by argument("user").help("Name of the new user.")

    private val roles by option("--role", metavar = "role").help("A role of the user; repeat it or separate roles by commas.").split(",").multiple()

    override suspend fun run() = withSolr { client, baseUrl ->
        if (user in users(client, baseUrl)) throw CliktError("The user $user exists; change the password with 'bin/solr auth user passwd $user'.")
        val password = password(user)
        command(client, "$baseUrl/admin/authentication", "set-user", buildJsonObject { put(user, JsonPrimitive(password)) })
        val roles = roles.flatten().map { it.trim() }.filter { it.isNotEmpty() }.distinct()
        if (roles.isNotEmpty()) setRoles(client, baseUrl, user, roles)
        echo("Added the user $user" + if (roles.isEmpty()) "." else " with the roles ${roles.joinToString()}.")
    }
}

internal class UserPasswdCommand : PasswordCommand(name = "passwd") {

    override fun help(context: Context) = "Change the password of a user of basic authentication; asks for the new password."

    private val user by argument("user").help("Name of the user.")

    override suspend fun run() = withSolr { client, baseUrl ->
        if (user !in users(client, baseUrl)) throw CliktError("There is no user $user.")
        command(client, "$baseUrl/admin/authentication", "set-user", buildJsonObject { put(user, JsonPrimitive(password(user))) })
        echo("Changed the password of $user. Update the credentials of bin/solr and other clients that use it.")
    }
}

internal class UserRemoveCommand : SecurityApiCommand(name = "remove") {

    override fun help(context: Context) = "Remove a user from basic authentication, with its roles."

    private val user by argument("user").help("Name of the user.")

    private val yes by yesOption()

    override suspend fun run() = withSolr { client, baseUrl ->
        val users = users(client, baseUrl)
        if (user !in users) throw CliktError("There is no user $user.")
        if (users.size == 1) throw CliktError("$user is the only user; add another before removing it, or disable authentication.")
        confirm("Remove the user $user?", yes)
        if (user in userRoles(client, baseUrl)) setRoles(client, baseUrl, user, emptyList())
        command(client, "$baseUrl/admin/authentication", "delete-user", JsonArray(listOf(JsonPrimitive(user))))
        echo("Removed the user $user.")
    }
}

internal class UserListCommand : SecurityApiCommand(name = "list") {

    override fun help(context: Context) = "List the users of basic authentication with their roles."

    override suspend fun run() = withSolr { client, baseUrl ->
        val users = users(client, baseUrl).sorted()
        val roles = userRoles(client, baseUrl)
        users.forEach { user ->
            echo(user + roles[user].orEmpty().takeIf { it.isNotEmpty() }?.joinToString(prefix = "  (", postfix = ")").orEmpty())
        }
    }
}

/** Grants or revokes roles of a user. */
internal abstract class RoleChangeCommand(name: String, private val grant: Boolean) : SecurityApiCommand(name) {

    private val user by argument("user").help("Name of the user.")

    private val roles by argument("roles").help("The roles, such as admin or search.").multiple(required = true)

    override suspend fun run() = withSolr { client, baseUrl ->
        val current = userRoles(client, baseUrl)[user].orEmpty()
        val changed = if (grant) (current + roles).distinct() else current - roles.toSet()
        if (changed == current) {
            echo("$user already ${if (grant) "has" else "lacks"} ${if (roles.size == 1) "that role" else "those roles"}; nothing changed.")
            return@withSolr
        }
        setRoles(client, baseUrl, user, changed)
        echo("$user now has " + if (changed.isEmpty()) "no roles." else "the roles ${changed.joinToString()}.")
    }
}

internal class RoleGrantCommand : RoleChangeCommand(name = "grant", grant = true) {
    override fun help(context: Context) = "Grant roles to a user."
}

internal class RoleRevokeCommand : RoleChangeCommand(name = "revoke", grant = false) {
    override fun help(context: Context) = "Revoke roles of a user."
}
