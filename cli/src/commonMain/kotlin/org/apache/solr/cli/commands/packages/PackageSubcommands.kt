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

package org.apache.solr.cli.commands.packages

import com.github.ajalt.clikt.command.SuspendingCliktCommand
import com.github.ajalt.clikt.core.CliktError
import com.github.ajalt.clikt.core.Context
import com.github.ajalt.clikt.core.UsageError
import com.github.ajalt.clikt.parameters.arguments.argument
import com.github.ajalt.clikt.parameters.arguments.help
import com.github.ajalt.clikt.parameters.arguments.optional
import com.github.ajalt.clikt.parameters.groups.provideDelegate
import com.github.ajalt.clikt.parameters.options.check
import com.github.ajalt.clikt.parameters.options.flag
import com.github.ajalt.clikt.parameters.options.help
import com.github.ajalt.clikt.parameters.options.multiple
import com.github.ajalt.clikt.parameters.options.option
import com.github.ajalt.clikt.parameters.options.split
import kotlinx.io.buffered
import kotlinx.io.files.Path
import kotlinx.io.files.SystemFileSystem
import kotlinx.io.readByteArray
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import org.apache.solr.cli.options.ConnectionOptions
import org.apache.solr.cli.options.OutputFormat
import org.apache.solr.cli.options.outputFormatOption
import org.apache.solr.cli.utils.toPrettyString
import org.apache.solr.cli.packages.PackageManager
import org.apache.solr.cli.packages.RepositoryClient
import org.apache.solr.cli.packages.parsePackageVersion
import org.apache.solr.cli.platform.platform
import org.apache.solr.cli.settings.SettingKeys

/** A `package` subcommand: it works with a [PackageManager] on the cluster given by the connection options. */
internal abstract class PackageSubcommand(name: String) : SuspendingCliktCommand(name = name) {

    private val connection by ConnectionOptions(this)

    protected suspend fun withManager(block: suspend (PackageManager) -> Unit) {
        val solrUrl = connection.solrUrl()
        val zkHost = connection.zkHost()
        val settings = connection.effectiveSettings()
        val services = platform()
        connection.httpClient().use { solr ->
            RepositoryClient(services.httpEngine(), settings[SettingKeys.HTTP_TIMEOUT_MS].toLong()).use { repositories ->
                connection.zkClient(zkHost).use { zk ->
                    val manager = PackageManager(
                        solr, solrUrl, zk, repositories,
                        out = { echo(it) },
                        err = { echo(it, err = true) },
                        ask = { question ->
                            echo(question, trailingNewline = false)
                            services.readLine()
                        },
                    )
                    block(manager)
                }
            }
        }
    }
}

private val COLLECTION_NAME = Regex("""[._A-Za-z0-9][._A-Za-z0-9-]*""")

private fun collectionsOption(command: SuspendingCliktCommand, help: String) = command.option("--collections", metavar = "collection[,collection...]")
    .help(help)
    .split(",")
    .check { list -> list.all { COLLECTION_NAME.matches(it) } }

internal class AddRepoCommand : PackageSubcommand(name = "add-repo") {
    override fun help(context: Context) = "Add a package repository and trust its key (publickey.der); the key is written into the Solr node's home, which must be on this machine."
    private val name by argument("name").help("Name of the repository.")
    private val url by argument("url").help("URL of the repository, which holds repository.json and publickey.der.")
    override suspend fun run() = withManager {
        it.addRepository(name, url)
        echo("Added repository: $name")
    }
}

internal class AddKeyCommand : PackageSubcommand(name = "add-key") {
    override fun help(context: Context) = "Trust a public key (DER) for package signatures; it is written into the Solr node's home, which must be on this machine."
    private val file by argument("file").help("The key file.")
    override suspend fun run() {
        val path = Path(platform().absolutePath(file))
        if (!SystemFileSystem.exists(path)) throw CliktError("No key file at $path")
        val key = SystemFileSystem.source(path).buffered().use { it.readByteArray() }
        withManager { it.addKey(key, path.name) }
    }
}

internal class ListInstalledCommand : PackageSubcommand(name = "list-installed") {
    override fun help(context: Context) = "List the installed packages."
    private val output by outputFormatOption()
    override suspend fun run() = withManager { manager ->
        val installed = manager.installed().values.flatten()
        if (output == OutputFormat.JSON) {
            echo(JsonArray(installed.map { buildJsonObject { put("name", it.name); put("version", it.version) } }).toPrettyString<JsonArray>())
            return@withManager
        }
        echo("Installed packages:\n-----")
        installed.forEach { echo(it.toString()) }
    }
}

internal class ListAvailableCommand : PackageSubcommand(name = "list-available") {
    override fun help(context: Context) = "List the packages the repositories offer."
    private val output by outputFormatOption()
    override suspend fun run() = withManager { manager ->
        val available = manager.availablePackages().values.sortedBy { it.second.name }
        if (output == OutputFormat.JSON) {
            echo(
                JsonArray(
                    available.map { (repository, pkg) ->
                        buildJsonObject {
                            put("name", pkg.name)
                            pkg.description?.let { put("description", it) }
                            put("repository", repository.name)
                            put("versions", JsonArray(pkg.versions.map { JsonPrimitive(it.version) }))
                        }
                    },
                ).toPrettyString<JsonArray>(),
            )
            return@withManager
        }
        echo("Available packages:\n-----")
        available.map { it.second }.forEach { pkg ->
            echo("${pkg.name} \t\t${pkg.description.orEmpty()}")
            pkg.versions.forEach { echo("\tVersion: ${it.version}") }
        }
    }
}

internal class ListDeployedCommand : PackageSubcommand(name = "list-deployed") {
    override fun help(context: Context) = "List the collections a package is deployed on, or the packages deployed on a collection."
    private val pkg by argument("package").help("Name of the package.").optional()
    private val collection by option("-c", "--collection", metavar = "collection").help("List the packages deployed on this collection.")
    override suspend fun run() {
        val collection = collection
        val pkg = pkg
        when {
            collection != null -> withManager { manager ->
                echo("Packages deployed on $collection:")
                manager.deployedOn(collection).values.forEach { echo("\t$it") }
            }
            pkg != null -> withManager { manager ->
                val deployed = manager.deployedCollections(pkg)
                if (deployed.isEmpty()) {
                    echo("Package $pkg not deployed on any collection.")
                } else {
                    echo("Collections on which package $pkg was deployed:")
                    deployed.forEach { (name, version) -> echo("\t$name($pkg:$version)") }
                }
            }
            else -> throw UsageError("Give a package name, or --collection to list the packages of a collection.")
        }
    }
}

internal class InstallCommand : PackageSubcommand(name = "install") {
    override fun help(context: Context) = "Install a package version from the repositories into the cluster's file store."
    private val pkg by argument("package").help("The package as name or name:version; the newest version by default.")
    override suspend fun run() {
        val (name, version) = parsePackageVersion(pkg)
        withManager { it.install(name, version) }
    }
}

internal class DeployCommand : PackageSubcommand(name = "deploy") {
    override fun help(context: Context) = "Deploy an installed package on collections or for the cluster."
    private val pkg by argument("package").help("The package as name or name:version; name:latest pegs the collections to the newest installed version.")
    private val collections by collectionsOption(this, "Deploy the package's collection-level plugins on these collections.")
    private val cluster by option("--cluster").help("Deploy the package's cluster-level plugins.").flag()
    private val params by option("--param", metavar = "name=value")
        .help("Value of a package parameter; repeat for more.")
        .multiple()
        .check("must be name=value") { list -> list.all { '=' in it && it.indexOf('=') > 0 } }
    private val update by option("--update").help("Move an existing deployment to this version.").flag()
    private val noPrompt by option("--no-prompt").help("Run the plugins' setup commands without asking.").flag()

    override suspend fun run() {
        val (name, version) = parsePackageVersion(pkg)
        val collections = collections.orEmpty()
        if (!cluster && collections.isEmpty()) {
            throw CliktError(
                "Either specify --cluster to deploy cluster level plugins or --collections <list-of-collections> to deploy collection level plugins",
            )
        }
        val overrides = params.associate { it.substringBefore('=') to it.substringAfter('=') }
        withManager { it.deploy(name, version, collections, cluster, overrides, update, noPrompt) }
    }
}

internal class UndeployCommand : PackageSubcommand(name = "undeploy") {
    override fun help(context: Context) = "Undeploy a package from collections or from the cluster."
    private val pkg by argument("package").help("Name of the package, without a version.")
    private val collections by collectionsOption(this, "Undeploy the package's collection-level plugins from these collections.")
    private val cluster by option("--cluster").help("Undeploy the package's cluster-level plugins.").flag()

    override suspend fun run() {
        val (name, version) = parsePackageVersion(pkg)
        if (version != null) throw CliktError("Only package name expected, without a version. Actual: $pkg")
        val collections = collections.orEmpty()
        if (!cluster && collections.isEmpty()) {
            throw CliktError(
                "Either specify --cluster to undeploy cluster level plugins or --collections <list-of-collections> to undeploy collection level plugins",
            )
        }
        withManager { it.undeploy(name, collections, cluster) }
    }
}

internal class UninstallCommand : PackageSubcommand(name = "uninstall") {
    override fun help(context: Context) = "Remove an installed package version that is deployed nowhere."
    private val pkg by argument("package").help("The package as name:version.")
    override suspend fun run() {
        val (name, version) = parsePackageVersion(pkg)
        if (version == null) throw CliktError("Package name and version are both required. Actual: $pkg")
        withManager { it.uninstall(name, version) }
    }
}
