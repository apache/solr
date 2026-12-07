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

package org.apache.solr.cli.packages

import com.github.ajalt.clikt.core.CliktError
import com.github.ajalt.clikt.core.ProgramResult
import io.ktor.http.encodeURLParameter
import io.ktor.http.encodeURLPathPart
import kotlinx.io.buffered
import kotlinx.io.files.Path
import kotlinx.io.files.SystemFileSystem
import kotlinx.serialization.builtins.ListSerializer
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonArray
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.contentOrNull
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.put
import org.apache.solr.cli.collections.v2Url
import org.apache.solr.cli.http.SolrApiError
import org.apache.solr.cli.http.SolrApiException
import org.apache.solr.cli.http.SolrHttpClient
import org.apache.solr.cli.utils.SolrJson
import org.apache.solr.cli.zk.ZkClient
import org.apache.solr.cli.zk.ZkException

/**
 * Installs, deploys and removes packages in a SolrCloud cluster, port of the Java tool's
 * `PackageManager` and `RepositoryManager`. Solr is reached through [solr] (with the user's
 * credentials), ZooKeeper through [zk], repositories through [repositories] (without them).
 * [ask] shows a question and returns the answer, `null` if there is none.
 */
internal class PackageManager(
    private val solr: SolrHttpClient,
    private val solrUrl: String,
    private val zk: ZkClient,
    private val repositories: RepositoryClient,
    private val out: (String) -> Unit,
    private val err: (String) -> Unit,
    private val ask: (String) -> String?,
) {

    private val api = v2Url(solrUrl)

    /** The node's root, which plugin command paths (`/api/...`) are below. */
    private val root = api.removeSuffix("/api")

    private var installedCache: Map<String, List<InstalledPackage>>? = null

    // repositories

    suspend fun repositoryList(): List<PackageRepository> {
        val json = zk.data(REPOSITORIES_PATH)?.decodeToString()?.takeIf { it.isNotBlank() } ?: return emptyList()
        return SolrJson.decodeFromString(ListSerializer(PackageRepository.serializer()), json)
    }

    /** The packages of every repository by name, a later repository's winning; with the repository each is in. */
    suspend fun availablePackages(): Map<String, Pair<PackageRepository, RepositoryPackage>> {
        val packages = mutableMapOf<String, Pair<PackageRepository, RepositoryPackage>>()
        for (repository in repositoryList()) {
            val url = RepositoryClient.resolve(repository.url, "repository.json")
            val list = try {
                SolrJson.decodeFromString(ListSerializer(RepositoryPackage.serializer()), repositories.get(url).decodeToString())
            } catch (e: CliktError) {
                throw e
            } catch (e: Exception) {
                throw CliktError("The repository ${repository.name} has an unreadable $url: ${e.message}", e)
            }
            list.forEach { packages[it.name] = repository to it }
        }
        return packages
    }

    suspend fun addRepository(name: String, url: String) {
        safeFileName(name)
        val existing = repositoryList()
        if (existing.any { it.name == name }) throw CliktError("A repository named $name exists already.")
        val key = repositories.get(RepositoryClient.resolve(url, "publickey.der"))
        val updated = existing + PackageRepository(name, url)
        zk.write(REPOSITORIES_PATH, SolrJson.encodeToString(ListSerializer(PackageRepository.serializer()), updated).encodeToByteArray())
        addKey(key, "$name.der")
    }

    /**
     * Makes the key [key] trusted under [fileName]: written into the file store of the Solr node's
     * home, which must be on this machine, then synced to the other nodes.
     */
    suspend fun addKey(key: ByteArray, fileName: String) {
        safeFileName(fileName)
        val info = SolrJson.parseToJsonElement(solr.get("${solrUrl.trimEnd('/')}/admin/info/system").body).jsonObject
        val home = info["solr_home"]?.jsonPrimitive?.contentOrNull ?: throw CliktError("The Solr at $solrUrl does not report its home directory.")
        val dir = Path(home, "filestore", "_trusted_", "keys")
        SystemFileSystem.createDirectories(dir)
        SystemFileSystem.sink(Path(dir, fileName)).buffered().use { it.write(key) }
        val meta = buildJsonObject { put("sha512", sha512Hex(key)) }.toString()
        SystemFileSystem.sink(Path(dir, ".$fileName.json")).buffered().use { it.write(meta.encodeToByteArray()) }
        solr.post("$api/cluster/filestore/commands/sync$KEYS_DIR/${fileName.encodeURLPathPart()}", "")
    }

    // installed packages

    /** Installed versions by package name, their manifests checked against their SHA-512. */
    suspend fun installed(): Map<String, List<InstalledPackage>> {
        installedCache?.let { return it }
        val json = zk.data(PACKAGES_PATH)?.decodeToString()?.takeIf { it.isNotBlank() }
        val packages = json?.let { SolrJson.parseToJsonElement(it).jsonObject["packages"] as? JsonObject } ?: JsonObject(emptyMap())
        val result = packages.mapValues { (name, versions) ->
            versions.jsonArray.map { entry ->
                val version = entry.jsonObject
                val manifest = fetchManifest(version.string("manifest")!!, version.string("manifestSHA512")!!)
                val files = (version["files"] as? JsonArray)?.map { it.jsonPrimitive.content }.orEmpty()
                InstalledPackage(name, version.string("version")!!, manifest, files)
            }
        }
        installedCache = result
        return result
    }

    private suspend fun fetchManifest(path: String, expectedSha512: String): PackageManifest {
        val text = solr.get("$api/cluster/filestore/files$path").body
        val actual = sha512Hex(text.encodeToByteArray())
        if (actual != expectedSha512) {
            throw CliktError(
                "The manifest SHA512 doesn't match expected SHA512. Possible unauthorized manipulation. " +
                    "Expected: $expectedSha512, calculated: $actual, manifest location: $path",
            )
        }
        return SolrJson.decodeFromString(PackageManifest.serializer(), text)
    }

    /** The installed [version] of [name]; the newest for `null`, `latest` or `$LATEST`. */
    suspend fun instance(name: String, version: String?): InstalledPackage? {
        val versions = installed()[name].orEmpty()
        versions.firstOrNull { it.version == version }?.let { return it }
        if (version != null && !version.equals(LATEST, ignoreCase = true) && version != PEGGED_TO_LATEST) return null
        return versions.maxWithOrNull { a, b -> SemVer.compare(a.version, b.version) }
    }

    // collections and cluster plugins

    /** The paramset [name] of [collection], `null` if it has none. */
    private suspend fun paramset(collection: String, name: String): JsonObject? = try {
        val body = solr.get("$api/collections/${collection.encodeURLPathPart()}/config/paramsets/$name").body
        SolrJson.parseToJsonElement(body).jsonObject["params"]?.jsonObject?.get(name) as? JsonObject
    } catch (e: SolrApiException) {
        if ((e.error as? SolrApiError.Http)?.code == 404) null else throw e
    }

    /** Package versions set on [collection]: undeployed packages (`null`) and the empty key left out. */
    private suspend fun packageVersions(collection: String): Map<String, String> =
        paramset(collection, "PKG_VERSIONS").orEmpty()
            .filterKeys { it.isNotEmpty() }
            .mapNotNull { (name, value) -> (value as? JsonPrimitive)?.contentOrNull?.let { name to it } }
            .toMap()

    /** The packages deployed on [collection], by name: the installed instance, or the version if it is not installed. */
    suspend fun deployedOn(collection: String): Map<String, String> = packageVersions(collection).mapValues { (name, version) ->
        instance(name, version)?.toString() ?: "$name:$version"
    }

    /** The collections [name] is deployed on, with the version each uses. */
    suspend fun deployedCollections(name: String): Map<String, String> =
        zk.children("/collections").mapNotNull { collection -> packageVersions(collection)[name]?.let { collection to it } }.toMap()

    /** The parameters [name] was deployed on [collection] with. */
    private suspend fun packageParams(name: String, collection: String): Map<String, String> =
        (paramset(collection, "packages")?.get(name) as? JsonObject).orEmpty()
            .mapNotNull { (key, value) -> (value as? JsonPrimitive)?.contentOrNull?.let { key to it } }
            .toMap()

    private suspend fun clusterPlugins(): JsonObject {
        val json = zk.data(CLUSTERPROPS_PATH)?.decodeToString()?.takeIf { it.isNotBlank() } ?: return JsonObject(emptyMap())
        return SolrJson.parseToJsonElement(json).jsonObject["plugin"] as? JsonObject ?: JsonObject(emptyMap())
    }

    /** Packages with cluster-level plugins, with those plugins' definitions. */
    private suspend fun clusterDeployed(): Map<String, Pair<InstalledPackage, List<JsonObject>>> =
        clusterPlugins().values.mapNotNull { it as? JsonObject }
            .filter { ':' in it.string("class").orEmpty() }
            .groupBy { it.string("class")!!.substringBefore(':') }
            .mapNotNull { (name, metas) -> instance(name, metas.first().string("version"))?.let { name to (it to metas) } }
            .toMap()

    private suspend fun ensureCollectionsExist(collections: List<String>) {
        val missing = collections.toSet() - zk.children("/collections").toSet()
        if (missing.isNotEmpty()) throw CliktError("Collection(s) doesn't exist: $missing")
    }

    // install

    suspend fun install(name: String, version: String?) {
        val (_, latest) = availablePackages()[name]?.let { (repo, pkg) -> repo to newest(pkg) }
            ?: throw CliktError("Package $name not found in any repository. Check list of available packages via \"solr package list-available\".")
        val pegged = deployedCollections(name).filterValues { it == PEGGED_TO_LATEST }.keys.toList()
        if (pegged.isNotEmpty()) out("Collections that will be affected (since they are configured to use \$LATEST): $pegged")
        installPackage(name, if (version == null || version == LATEST) latest.version else version)
        if (pegged.isNotEmpty()) {
            val updated = instance(name, LATEST)!!
            val verified = verify(updated, pegged, cluster = false, overrides = emptyMap())
            out("Verifying version ${updated.version} on $pegged, result: $verified")
            if (!verified) throw CliktError("Failed verification after deployment")
        }
        out("$name installed.")
    }

    private fun newest(pkg: RepositoryPackage): PackageRelease =
        pkg.versions.maxWithOrNull { a, b -> SemVer.compare(a.version, b.version) } ?: throw CliktError("Package ${pkg.name} has no versions.")

    private suspend fun installPackage(name: String, version: String) {
        if (instance(name, version)?.version == version) throw CliktError("Package $name:$version is already installed.")
        val (repository, pkg) = availablePackages()[name]!!
        val release = pkg.versions.firstOrNull { it.version == version || sameVersion(it.version, version) }
            ?: throw CliktError("Package $name:$version does not exist in any repository.")
        val artifacts = release.artifacts.map { artifact ->
            val url = RepositoryClient.resolve(repository.url, artifact.url)
            val fileName = safeFileName(url.substringBefore('?').substringAfterLast('/'))
            Triple(fileName, repositories.get(url), artifact.sig)
        }
        out("Posting manifest...")
        val manifest = release.manifest?.toString()
            ?: artifacts.firstNotNullOfOrNull { (_, bytes, _) -> zipEntry(bytes, "manifest.json")?.decodeToString() }
            ?: throw CliktError("No manifest found for package: $name, version: $version")
        SolrJson.decodeFromString(PackageManifest.serializer(), manifest)
        val manifestPath = "/package/$name/$version/manifest.json"
        upload(manifestPath, manifest.encodeToByteArray(), null)
        out("Posting artifacts...")
        val files = artifacts.map { (fileName, bytes, sig) ->
            "/package/$name/$version/$fileName".also { upload(it, bytes, sig) }
        }
        out("Executing Package API to register this package...")
        val body = buildJsonObject {
            put("version", version)
            put("files", buildJsonArray { files.forEach { add(JsonPrimitive(it)) } })
            put("manifest", manifestPath)
            put("manifestSHA512", sha512Hex(manifest.encodeToByteArray()))
        }
        solr.post("$api/cluster/packages/${name.encodeURLPathPart()}/versions", body.toString())
        out("Package version registered successfully.")
        installedCache = null
    }

    private fun sameVersion(a: String, b: String) = runCatching { SemVer.compare(a, b) == 0 }.getOrDefault(false)

    private suspend fun upload(path: String, bytes: ByteArray, sig: String?) {
        val url = "$api/cluster/filestore/files$path" + (sig?.let { "?sig=${it.encodeURLParameter()}" } ?: "")
        val response = SolrJson.parseToJsonElement(solr.put(url, bytes).body).jsonObject
        val uploaded = response.string("file")
        if (uploaded != path) throw CliktError("Mismatch in file uploaded. Uploaded: $uploaded, Original: $path")
    }

    // deploy

    suspend fun deploy(
        name: String,
        version: String?,
        collections: List<String>,
        cluster: Boolean,
        overrides: Map<String, String>,
        update: Boolean,
        noPrompt: Boolean,
    ) {
        ensureCollectionsExist(collections)
        val instance = instance(name, version)
            ?: throw CliktError("Package instance doesn't exist: $name:${version ?: LATEST}. Use install command to install this version first.")
        instance.manifest.versionConstraint?.let { constraint ->
            val solrVersion = solrVersion()
            if (!SemVer.satisfies(solrVersion, constraint)) {
                throw CliktError("Version incompatible! Solr version: $solrVersion, package version constraint: $constraint")
            }
        }
        val clusterSucceeded = !cluster || deployClusterPlugins(instance, update, noPrompt, overrides)
        val previouslyDeployed = deployOnCollections(instance, version == LATEST, update, noPrompt, collections, overrides)
        val deployed = collections - previouslyDeployed.toSet()
        val verified = verify(instance, deployed, cluster, overrides)
        if (verified) out("Deployed on $deployed and verified package: ${instance.name}, version: ${instance.version}")
        if (!clusterSucceeded || previouslyDeployed.isNotEmpty() || !verified) throw CliktError("Deployment failed")
        out("Deployment successful")
    }

    private suspend fun solrVersion(): String {
        val info = SolrJson.parseToJsonElement(solr.get("${solrUrl.trimEnd('/')}/admin/info/system").body).jsonObject
        return (info["lucene"] as? JsonObject)?.string("solr-spec-version")
            ?: throw CliktError("The Solr at $solrUrl does not report its version.")
    }

    /** Deploys on each collection; returns those it was deployed on already. */
    private suspend fun deployOnCollections(
        instance: InstalledPackage,
        pegToLatest: Boolean,
        update: Boolean,
        noPrompt: Boolean,
        collections: List<String>,
        overrides: Map<String, String>,
    ): List<String> {
        val previouslyDeployed = mutableListOf<String>()
        val pinned = if (pegToLatest) PEGGED_TO_LATEST else instance.version
        for (collection in collections) {
            val params = paramsPath(collection)
            val versions = paramset(collection, "PKG_VERSIONS")
            val deployed = (versions?.get(instance.name) as? JsonPrimitive)?.contentOrNull?.let { instance(instance.name, it) }
            if (deployed == instance && !pegToLatest) {
                err("Package $instance already deployed on $collection")
                previouslyDeployed += collection
                continue
            }
            if (deployed != null && deployed != instance && !update) {
                err("Package $deployed already deployed on $collection. To update to $instance, pass --update parameter.")
                previouslyDeployed += collection
                continue
            }
            val collectionOverrides = (if (update) packageParams(instance.name, collection) else emptyMap()) + overrides
            val packagesOp = if (paramset(collection, "packages") != null) "update" else "set"
            solr.post(params, paramsBody(packagesOp, "packages", instance.name, JsonObject(collectionOverrides.mapValues { JsonPrimitive(it.value) })))
            solr.post(params, paramsBody(if (versions != null) "update" else "set", "PKG_VERSIONS", instance.name, JsonPrimitive(pinned)))
            if (update || pegToLatest) refresh(instance.name)
            if (!update) {
                for (plugin in instance.manifest.plugins.filter { it.isCollection }) {
                    val system = systemParams(instance, plugin, collection)
                    runPluginCommand(plugin, plugin.setupCommand, "setup", instance.manifest.parameterDefaults, collectionOverrides, system, noPrompt)
                }
            }
            solr.post(params, paramsBody("update", "PKG_VERSIONS", instance.name, JsonPrimitive(pinned)))
        }
        if (previouslyDeployed.isNotEmpty()) {
            err("Already Deployed on $previouslyDeployed, package: ${instance.name}, version: ${instance.version}")
        }
        return previouslyDeployed
    }

    /** Sets up, or with [update] moves to [instance], its cluster-level plugins; whether all went well. */
    private suspend fun deployClusterPlugins(instance: InstalledPackage, update: Boolean, noPrompt: Boolean, overrides: Map<String, String>): Boolean {
        var failed = false
        var count = 0
        val clusterPlugins = instance.manifest.plugins.filter { it.isCluster }
        if (update) {
            for (plugin in clusterPlugins) {
                val deployed = clusterDeployed()[instance.name]
                if (deployed == null) {
                    err("Cluster level plugin ${plugin.name} from package ${instance.name} not deployed. To deploy, remove the --update parameter.")
                    failed = true
                    continue
                }
                for (meta in deployed.second) {
                    out("Updating this plugin: $meta")
                    val body = buildJsonObject { put("update", JsonObject(meta + ("version" to JsonPrimitive(instance.version)))) }.toString()
                    out("Posting $body to $CLUSTER_PLUGINS_PATH")
                    solr.post("$root$CLUSTER_PLUGINS_PATH", body)
                }
                count++
            }
            if (count > 0) out("$count cluster level plugins updated.") else failed = noneDone("No cluster level plugin updated.")
        } else {
            for (plugin in clusterPlugins) {
                val existing = clusterPlugins()
                val deployed = existing["${instance.name}:${plugin.name}"] != null || existing.values.any {
                    it is JsonObject && it.string("name") == plugin.name && it.string("class").orEmpty().startsWith("${instance.name}:")
                }
                if (deployed) {
                    err("Cluster level plugin ${plugin.name} from package ${instance.name} already deployed. To update to $instance, pass --update parameter.")
                    failed = true
                    continue
                }
                val system = systemParams(instance, plugin, null)
                if (runPluginCommand(plugin, plugin.setupCommand, "setup", instance.manifest.parameterDefaults, overrides, system, noPrompt)) count++
            }
            if (count > 0) out("$count cluster level plugins setup.") else failed = noneDone("No cluster level plugin setup.")
        }
        return !failed
    }

    private fun noneDone(message: String): Boolean {
        err(message)
        return true
    }

    /**
     * Runs a plugin's setup or uninstall [command], a POST, after asking unless [noPrompt]; whether it
     * ran. A plugin without one is reported.
     */
    private suspend fun runPluginCommand(
        plugin: PackagePlugin,
        command: PluginCommand?,
        kind: String,
        defaults: Map<String, String>,
        overrides: Map<String, String>,
        system: Map<String, String>,
        noPrompt: Boolean,
    ): Boolean {
        if (command == null || command.method.isNullOrEmpty()) {
            err("There is no $kind command to execute for plugin: ${plugin.name}")
            return false
        }
        if (!command.method.equals("POST", ignoreCase = true)) throw CliktError("Non-POST method not supported for $kind commands")
        val payload = resolvePlaceholders((command.payload ?: JsonNull).toString(), defaults, overrides, system)
        val path = resolvePlaceholders(command.path.orEmpty(), defaults, overrides, system)
        out("Executing $payload for path:$path")
        if (!noPrompt && !confirmed(kind)) return false
        solr.post(nodeUrl(path), payload)
        return true
    }

    private fun confirmed(kind: String): Boolean {
        val answer = ask("Execute this command. (If you choose no, you can manually deploy/undeploy this plugin later) (y/n): ")
        if (answer?.trim()?.lowercase() in setOf("y", "yes")) return true
        err("Skipping $kind command for deploying (deployment verification may fail). Please run this step manually or refer to package documentation.")
        return false
    }

    /** The URL of a plugin command's [path], which must stay on the Solr node. */
    private fun nodeUrl(path: String): String {
        if (!path.startsWith('/') || path.startsWith("//")) throw CliktError("A plugin command's path must start with a single /: $path")
        return root + path
    }

    private fun systemParams(instance: InstalledPackage, plugin: PackagePlugin, collection: String?) = buildMap {
        collection?.let { put("collection", it) }
        put("package-name", instance.name)
        put("package-version", instance.version)
        put("plugin-name", plugin.name)
    }

    private fun paramsPath(collection: String) = "$api/collections/${collection.encodeURLPathPart()}/config/params"

    private fun paramsBody(op: String, paramset: String, name: String, value: JsonElement): String =
        buildJsonObject { put(op, buildJsonObject { put(paramset, buildJsonObject { put(name, value) }) }) }.toString()

    private suspend fun refresh(name: String) {
        solr.post("$api/cluster/packages/${name.encodeURLPathPart()}/refresh", "")
    }

    /**
     * Runs the verify command of each plugin of [instance], on each of [collections] or, with
     * [cluster], for the cluster, with the parameter [overrides] of the deployment; whether every
     * check matched.
     */
    suspend fun verify(instance: InstalledPackage, collections: List<String>, cluster: Boolean, overrides: Map<String, String>): Boolean {
        var success = true
        for (plugin in instance.manifest.plugins) {
            val command = plugin.verifyCommand?.takeIf { !it.path.isNullOrEmpty() } ?: continue
            val targets: List<Pair<String?, Map<String, String>>> = when {
                plugin.isCluster -> if (cluster) listOf(null to overrides) else emptyList()
                // the overrides just written may not have reached every node yet
                else -> collections.map { it to packageParams(instance.name, it) + overrides }
            }
            for ((collection, params) in targets) {
                val system = systemParams(instance, plugin, collection)
                val defaults = instance.manifest.parameterDefaults
                val path = resolvePlaceholders(command.path!!, defaults, params, system)
                out("Executing $root$path for " + (collection?.let { "collection:$it" } ?: "cluster level plugin"))
                if (!command.method.equals("GET", ignoreCase = true)) throw CliktError("Non-GET method not supported for verify commands")
                val response = try {
                    solr.get(nodeUrl(path)).body
                } catch (e: SolrApiException) {
                    err("Failed to deploy plugin: ${plugin.name}: ${e.message}")
                    success = false
                    continue
                }
                out(response)
                val actual = readJsonPath(response, resolvePlaceholders(command.condition.orEmpty(), defaults, params, system))
                if (actual == null) {
                    err("Failed to deploy plugin: ${plugin.name}")
                    success = false
                    continue
                }
                val expected = resolvePlaceholders(command.expected.orEmpty(), defaults, params, system)
                out("Actual: $actual, expected: $expected")
                if (expected != actual) {
                    err("Failed to deploy plugin: ${plugin.name}")
                    success = false
                }
            }
        }
        return success
    }

    // undeploy, uninstall

    suspend fun undeploy(name: String, collections: List<String>, cluster: Boolean) {
        ensureCollectionsExist(collections)
        var failed = false
        if (cluster) {
            val deployed = clusterDeployed()[name]?.first
            if (deployed == null) {
                err("Cluster level plugins from package $name not deployed.")
                failed = true
            } else {
                for (plugin in deployed.manifest.plugins.filter { it.isCluster }) {
                    val system = systemParams(deployed, plugin, null)
                    runPluginCommand(plugin, plugin.uninstallCommand, "uninstall", deployed.manifest.parameterDefaults, emptyMap(), system, noPrompt = true)
                }
            }
        }
        for (collection in collections) {
            val version = packageVersions(collection)[name]
            val deployed = version?.let { instance(name, it) }
            if (deployed == null) {
                err("Package $name not deployed on collection $collection")
                failed = true
                continue
            }
            val params = packageParams(name, collection)
            for (plugin in deployed.manifest.plugins.filter { it.isCollection }) {
                val system = systemParams(deployed, plugin, collection)
                runPluginCommand(plugin, plugin.uninstallCommand, "uninstall", deployed.manifest.parameterDefaults, params, system, noPrompt = true)
            }
            solr.post(paramsPath(collection), paramsBody("update", "PKG_VERSIONS", name, JsonNull))
            refresh(name)
        }
        if (failed) throw ProgramResult(1)
    }

    suspend fun uninstall(name: String, version: String) {
        val instance = instance(name, version)
            ?: throw CliktError("Package $name:$version doesn't exist. Use the install command to install this package version first.")
        deployedCollections(name).filterValues { it == instance.version }.keys.firstOrNull()?.let { collection ->
            throw CliktError(
                "Package $name is currently deployed on collection: $collection. Undeploy the package with " +
                    "undeploy <package-name> --collections <collection1>[,<collection2>,...] before attempting to uninstall the package.",
            )
        }
        clusterDeployed()[name]?.takeIf { it.first.version == instance.version }?.let { (_, metas) ->
            throw CliktError(
                "Package $name is currently deployed as a cluster-level plugin ($metas). Undeploy the package with " +
                    "undeploy <package-name> --cluster before uninstalling the package.",
            )
        }
        out("Executing Package API to remove this package...")
        solr.delete("$api/cluster/packages/${name.encodeURLPathPart()}/versions/${instance.version.encodeURLPathPart()}")
        out("Package version deleted from Package API.")
        out("Executing Package Store API to remove the $name package...")
        for (file in instance.files + "/package/$name/${instance.version}/manifest.json") {
            try {
                zk.rm("$PACKAGE_STORE_PATH$file", recursive = false)
            } catch (_: ZkException) {
                // the file store keeps no entry for it
            }
            out("Deleting $file")
            solr.delete("$api/cluster/filestore/files$file")
        }
        out("Package uninstalled: $name:${instance.version}")
    }

    private fun JsonObject.string(name: String): String? = (this[name] as? JsonPrimitive)?.contentOrNull

    companion object {
        const val REPOSITORIES_PATH = "/repositories.json"
        const val PACKAGES_PATH = "/packages.json"
        const val CLUSTERPROPS_PATH = "/clusterprops.json"
        const val PACKAGE_STORE_PATH = "/packagestore"
        const val CLUSTER_PLUGINS_PATH = "/api/cluster/plugin"
        const val KEYS_DIR = "/_trusted_/keys"
    }
}
