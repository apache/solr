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

import io.ktor.http.HttpStatusCode
import kotlin.random.Random
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue
import kotlinx.coroutines.runBlocking
import kotlinx.io.buffered
import kotlinx.io.files.Path
import kotlinx.io.files.SystemFileSystem
import kotlinx.io.files.SystemTemporaryDirectory
import kotlinx.io.readString
import kotlinx.io.writeString
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import org.apache.solr.cli.packages.sha512Hex
import org.apache.solr.cli.runCli
import org.apache.solr.cli.testing.FakePlatformServices

/**
 * The `package` commands against a fake Solr: its v2 APIs answer from [paramsets] and [routes],
 * its ZooKeeper from the fake's nodes, and the repository from [repository].
 */
class PackageCommandTest {

    private val platform = FakePlatformServices()
    private val zk get() = platform.zk
    private val home = Path(SystemTemporaryDirectory, "solr-cli-package-${Random.nextLong().toULong()}")

    private val solr = "http://h:8983"
    private val api = "$solr/api"
    private val repoUrl = "http://repo.example/repo"
    private var solrVersion = "10.1.0"

    /** Paramsets by `collection/name`; a missing one answers 404. */
    private val paramsets = mutableMapOf<String, String>()

    /** Extra answers by URL. */
    private val routes = mutableMapOf<String, String>()

    private val manifest = """
        {"version-constraint":">=9.0.0","plugins":[{"name":"request-handler",
          "setup-command":{"path":"/api/collections/${'$'}{collection}/config","method":"POST",
            "payload":{"add-requesthandler":{"name":"${'$'}{RH-HANDLER-PATH}","class":"question-answer:fullstory.QARequestHandler"}}},
          "uninstall-command":{"path":"/api/collections/${'$'}{collection}/config","method":"POST",
            "payload":{"delete-requesthandler":"${'$'}{RH-HANDLER-PATH}"}},
          "verify-command":{"path":"/api/collections/${'$'}{collection}/config/requestHandler?componentName=${'$'}{RH-HANDLER-PATH}&meta=true",
            "method":"GET","condition":"${'$'}['config'].['requestHandler'].['${'$'}{RH-HANDLER-PATH}'].['_packageinfo_'].['version']",
            "expected":"${'$'}{package-version}"}}],
         "parameter-defaults":{"RH-HANDLER-PATH":"/mypath"}}
    """.trimIndent()

    private val clusterManifest = """
        {"plugins":[{"name":"listener","type":"cluster",
          "setup-command":{"path":"/api/cluster/plugin","method":"POST",
            "payload":{"add":{"name":"${'$'}{plugin-name}","class":"${'$'}{package-name}:org.example.Listener","version":"${'$'}{package-version}"}}},
          "uninstall-command":{"path":"/api/cluster/plugin","method":"POST","payload":{"remove":"${'$'}{plugin-name}"}}}]}
    """.trimIndent()

    private var repository = """
        [{"name":"question-answer","description":"A question answering handler","versions":[
          {"version":"1.0.0","date":"2020-01-01","artifacts":[{"url":"qa-1.0.0.jar","sig":"SIG1"}],"manifest":$manifest},
          {"version":"1.1.0","date":"2020-02-01","artifacts":[{"url":"qa-1.1.0.jar","sig":"SIG2"}],"manifest":$manifest}]},
         {"name":"cluster-pkg","description":"A cluster listener","versions":[
          {"version":"2.0.0","artifacts":[{"url":"cl-2.0.0.jar"}],"manifest":$clusterManifest}]}]
    """.trimIndent()

    private class Result(val code: Int, val out: String, val err: String) {
        val all get() = out + err
    }

    init {
        zk.nodes["/repositories.json"] = """[{"name":"repo","url":"$repoUrl"}]"""
        zk.nodes["/collections/films/state.json"] = "{}"
        zk.nodes["/collections/books/state.json"] = "{}"
        platform.answer = { call ->
            val url = call.url
            routes[url] ?: when {
                url == "$repoUrl/repository.json" -> repository
                url.startsWith("$repoUrl/") && url.endsWith(".jar") -> "JAR:" + url.substringAfterLast('/')
                url == "$repoUrl/publickey.der" -> "KEY"
                url.endsWith("/admin/info/system") ->
                    """{"zkHost":"zk1:2181","solr_home":"${home.toString().replace("\\", "\\\\")}","lucene":{"solr-spec-version":"$solrVersion"}}"""
                url.startsWith("$api/cluster/filestore/files") && call.method == "PUT" ->
                    """{"file":"${url.removePrefix("$api/cluster/filestore/files").substringBefore('?')}"}"""
                url.startsWith("$api/cluster/filestore/files") && call.method == "GET" -> installedManifests[url.removePrefix("$api/cluster/filestore/files")]
                url.contains("/config/paramsets/") -> paramsets[url.substringAfter("/collections/").replace("/config/paramsets/", "/")]
                else -> "{}"
            }
        }
        platform.failWith = { call ->
            val url = call.url
            when {
                url.contains("/config/paramsets/") && paramsets[url.substringAfter("/collections/").replace("/config/paramsets/", "/")] == null -> HttpStatusCode.NotFound
                url.startsWith("$api/cluster/filestore/files") && call.method == "GET" && installedManifests[url.removePrefix("$api/cluster/filestore/files")] == null -> HttpStatusCode.NotFound
                else -> null
            }
        }
    }

    /** Manifests in the file store by path. */
    private val installedManifests = mutableMapOf<String, String>()

    /** Registers [name]:[version] as installed, with [manifestJson] in the file store. */
    private fun installed(name: String, version: String, manifestJson: String = manifest, sha: String = sha512Hex(manifestJson.encodeToByteArray())) {
        val path = "/package/$name/$version/manifest.json"
        installedManifests[path] = manifestJson
        val entry = """{"version":"$version","manifest":"$path","manifestSHA512":"$sha","files":["/package/$name/$version/$name-$version.jar"]}"""
        val existing = zk.nodes["/packages.json"]?.let { Json.parseToJsonElement(it).jsonObject["packages"]!!.jsonObject } ?: emptyMap()
        val versions = existing[name]?.jsonArray?.map { it.toString() }.orEmpty() + entry
        val others = existing.filterKeys { it != name }.map { (k, v) -> "\"$k\":$v" }
        zk.nodes["/packages.json"] = """{"packages":{${(others + "\"$name\":[${versions.joinToString(",")}]").joinToString(",")}}}"""
    }

    @AfterTest
    fun cleanup() {
        fun delete(path: Path) {
            if (SystemFileSystem.metadataOrNull(path)?.isDirectory == true) SystemFileSystem.list(path).forEach(::delete)
            if (SystemFileSystem.exists(path)) SystemFileSystem.delete(path)
        }
        delete(home)
    }

    private fun pkg(vararg args: String): Result = runBlocking {
        val out = StringBuilder()
        val err = StringBuilder()
        val code = runCli(
            args = listOf("package") + args + listOf("-s", solr),
            env = emptyMap(),
            out = { out.append(it) },
            err = { err.append(it) },
            platform = platform,
        )
        Result(code, out.toString(), err.toString())
    }

    private fun posts(url: String) = platform.calls.filter { it.method == "POST" && it.url == url }.map { Json.parseToJsonElement(it.body) }

    private fun json(text: String): JsonElement = Json.parseToJsonElement(text)

    // list-available, add-repo, add-key

    @Test
    fun listAvailableShowsEveryPackageOfTheRepositoriesWithoutSendingCredentials() {
        val result = runBlocking {
            val out = StringBuilder()
            val code = runCli(
                listOf("package", "list-available", "-s", solr, "--credentials", "solr:SolrRocks"),
                env = emptyMap(),
                out = { out.append(it) },
                err = { out.append(it) },
                platform = platform,
            )
            Result(code, out.toString(), "")
        }
        assertEquals(0, result.code, result.all)
        val lines = result.out.lines()
        assertEquals("Available packages:", lines[0])
        assertTrue("cluster-pkg \t\tA cluster listener" in lines, result.out)
        assertTrue("question-answer \t\tA question answering handler" in lines, result.out)
        assertTrue("\tVersion: 1.1.0" in lines, result.out)
        assertTrue(lines.indexOf("cluster-pkg \t\tA cluster listener") < lines.indexOf("question-answer \t\tA question answering handler"))
        val repoCall = platform.calls.single { it.url == "$repoUrl/repository.json" }
        assertNull(repoCall.authorization)
        assertTrue(platform.calls.single { it.url.endsWith("/admin/info/system") }.authorization != null)
    }

    @Test
    fun addRepoStoresTheRepositoryAndTrustsItsKey() {
        val result = pkg("add-repo", "other", "http://repo.example/repo/")
        assertEquals(0, result.code, result.all)
        assertContains(result.out, "Added repository: other")
        val repos = json(zk.nodes["/repositories.json"]!!).jsonArray.map { it.jsonObject["name"]!!.jsonPrimitive.content to it.jsonObject["url"]!!.jsonPrimitive.content }
        assertEquals(listOf("repo" to repoUrl, "other" to "http://repo.example/repo/"), repos)
        val key = Path(home, "filestore", "_trusted_", "keys", "other.der")
        assertEquals("KEY", SystemFileSystem.source(key).buffered().use { it.readString() })
        val meta = SystemFileSystem.source(Path(home, "filestore", "_trusted_", "keys", ".other.der.json")).buffered().use { it.readString() }
        assertEquals(sha512Hex("KEY".encodeToByteArray()), json(meta).jsonObject["sha512"]!!.jsonPrimitive.content)
        assertEquals(1, platform.calls.count { it.method == "POST" && it.url == "$api/cluster/filestore/commands/sync/_trusted_/keys/other.der" })
    }

    @Test
    fun addRepoRefusesANameThatIsNoPlainFileName() {
        val result = pkg("add-repo", "../evil", repoUrl)
        assertEquals(1, result.code, result.all)
        assertContains(result.err, "../evil")
        assertFalse(zk.operations.any { it.startsWith("write") })
    }

    @Test
    fun addRepoRefusesARepositoryNameInUse() {
        val result = pkg("add-repo", "repo", "http://elsewhere.example/r")
        assertEquals(1, result.code, result.all)
        assertContains(result.err, "repo")
        assertFalse(zk.operations.any { it.startsWith("write") })
    }

    @Test
    fun addKeyUploadsALocalKeyFile() {
        SystemFileSystem.createDirectories(home)
        val file = Path(home, "my.der")
        SystemFileSystem.sink(file).buffered().use { it.writeString("MYKEY") }
        val result = pkg("add-key", file.toString())
        assertEquals(0, result.code, result.all)
        assertTrue(SystemFileSystem.exists(Path(home, "filestore", "_trusted_", "keys", "my.der")))
        assertTrue(platform.calls.any { it.url == "$api/cluster/filestore/commands/sync/_trusted_/keys/my.der" })
    }

    // install

    @Test
    fun installUploadsTheManifestAndArtifactsThenRegistersTheVersion() {
        val result = pkg("install", "question-answer:1.0.0")
        assertEquals(0, result.code, result.all)
        val puts = platform.calls.filter { it.method == "PUT" }
        assertEquals(
            listOf(
                "$api/cluster/filestore/files/package/question-answer/1.0.0/manifest.json",
                "$api/cluster/filestore/files/package/question-answer/1.0.0/qa-1.0.0.jar?sig=SIG1",
            ),
            puts.map { it.url },
        )
        assertEquals("JAR:qa-1.0.0.jar", puts[1].body)
        val uploadedManifest = puts[0].body
        assertEquals(json(manifest), json(uploadedManifest))
        val add = posts("$api/cluster/packages/question-answer/versions").single().jsonObject
        assertEquals("1.0.0", add["version"]!!.jsonPrimitive.content)
        assertEquals(listOf("/package/question-answer/1.0.0/qa-1.0.0.jar"), add["files"]!!.jsonArray.map { it.jsonPrimitive.content })
        assertEquals("/package/question-answer/1.0.0/manifest.json", add["manifest"]!!.jsonPrimitive.content)
        assertEquals(sha512Hex(uploadedManifest.encodeToByteArray()), add["manifestSHA512"]!!.jsonPrimitive.content)
        assertContains(result.out, "Package version registered successfully.")
        assertContains(result.out, "question-answer installed.")
        assertTrue(platform.calls.filter { it.url.startsWith(repoUrl) }.all { it.authorization == null })
    }

    @Test
    fun installWithoutAVersionTakesTheLatestRelease() {
        val result = pkg("install", "question-answer")
        assertEquals(0, result.code, result.all)
        assertTrue(platform.calls.any { it.url == "$repoUrl/qa-1.1.0.jar" })
        assertTrue(platform.calls.none { it.url == "$repoUrl/qa-1.0.0.jar" })
    }

    @Test
    fun installOfAnInstalledVersionFails() {
        installed("question-answer", "1.0.0")
        val result = pkg("install", "question-answer:1.0.0")
        assertEquals(1, result.code, result.all)
        assertContains(result.err, "already installed")
        assertTrue(platform.calls.none { it.method == "PUT" })
    }

    @Test
    fun installOfAPackageInNoRepositoryFails() {
        val result = pkg("install", "nope")
        assertEquals(1, result.code, result.all)
        assertContains(result.err, "Package nope not found in any repository. Check list of available packages via \"solr package list-available\".")
    }

    @Test
    fun installOfAVersionInNoRepositoryFails() {
        val result = pkg("install", "question-answer:9.9.9")
        assertEquals(1, result.code, result.all)
        assertContains(result.err, "Package question-answer:9.9.9 does not exist in any repository.")
    }

    @Test
    fun installVerifiesTheCollectionsPeggedToTheLatestVersion() {
        installed("question-answer", "1.0.0")
        paramsets["films/PKG_VERSIONS"] = """{"params":{"PKG_VERSIONS":{"question-answer":"${'$'}LATEST"}}}"""
        routes["$api/collections/films/config/requestHandler?componentName=/mypath&meta=true"] =
            """{"config":{"requestHandler":{"/mypath":{"_packageinfo_":{"version":"1.1.0"}}}}}"""
        // the new version is in the file store once it is registered
        val afterInstall = platform.answer
        platform.answer = { call ->
            if (call.url == "$api/cluster/packages/question-answer/versions") installed("question-answer", "1.1.0")
            afterInstall(call)
        }
        val result = pkg("install", "question-answer:1.1.0")
        assertEquals(0, result.code, result.all)
        assertContains(result.out, "Collections that will be affected (since they are configured to use \$LATEST): [films]")
        assertContains(result.out, "Verifying version 1.1.0 on [films], result: true")
    }

    // deploy

    private val films = "$api/collections/films/config/params"

    @Test
    fun deploySetsTheCollectionParamsRunsTheSetupAndVerifies() {
        installed("question-answer", "1.0.0")
        routes["$api/collections/films/config/requestHandler?componentName=/mypath&meta=true"] =
            """{"config":{"requestHandler":{"/mypath":{"_packageinfo_":{"version":"1.0.0"}}}}}"""
        val result = pkg("deploy", "question-answer:1.0.0", "--collections", "films", "--no-prompt")
        assertEquals(0, result.code, result.all)
        assertEquals(
            listOf(
                json("""{"set":{"packages":{"question-answer":{}}}}"""),
                json("""{"set":{"PKG_VERSIONS":{"question-answer":"1.0.0"}}}"""),
                json("""{"update":{"PKG_VERSIONS":{"question-answer":"1.0.0"}}}"""),
            ),
            posts(films),
        )
        assertEquals(
            listOf(json("""{"add-requesthandler":{"name":"/mypath","class":"question-answer:fullstory.QARequestHandler"}}""")),
            posts("$api/collections/films/config"),
        )
        assertContains(result.out, "Deployed on [films] and verified package: question-answer, version: 1.0.0")
        assertContains(result.out, "Deployment successful")
    }

    @Test
    fun deployKeepsOtherPackagesVersionsAndAppliesParameters() {
        installed("question-answer", "1.0.0")
        paramsets["films/PKG_VERSIONS"] = """{"params":{"PKG_VERSIONS":{"other":"2.0.0"}}}"""
        paramsets["films/packages"] = """{"params":{"packages":{"other":{}}}}"""
        routes["$api/collections/films/config/requestHandler?componentName=/other&meta=true"] =
            """{"config":{"requestHandler":{"/other":{"_packageinfo_":{"version":"1.0.0"}}}}}"""
        val result = pkg("deploy", "question-answer", "--collections", "films", "--param", "RH-HANDLER-PATH=/other", "--no-prompt")
        assertEquals(0, result.code, result.all)
        val params = posts(films)
        assertEquals(json("""{"update":{"packages":{"question-answer":{"RH-HANDLER-PATH":"/other"}}}}"""), params[0])
        assertEquals(json("""{"update":{"PKG_VERSIONS":{"question-answer":"1.0.0"}}}"""), params[1])
        assertEquals(
            "/other",
            posts("$api/collections/films/config").single().jsonObject["add-requesthandler"]!!.jsonObject["name"]!!.jsonPrimitive.content,
        )
    }

    @Test
    fun deployToLatestPegsTheCollectionAndRefreshesThePackage() {
        installed("question-answer", "1.0.0")
        routes["$api/collections/films/config/requestHandler?componentName=/mypath&meta=true"] =
            """{"config":{"requestHandler":{"/mypath":{"_packageinfo_":{"version":"1.0.0"}}}}}"""
        val result = pkg("deploy", "question-answer:latest", "--collections", "films", "--no-prompt")
        assertEquals(0, result.code, result.all)
        assertEquals(json("""{"set":{"PKG_VERSIONS":{"question-answer":"${'$'}LATEST"}}}"""), posts(films)[1])
        assertEquals(1, platform.calls.count { it.method == "POST" && it.url == "$api/cluster/packages/question-answer/refresh" })
    }

    @Test
    fun deployWithoutPromptConsentSkipsTheSetupCommand() {
        installed("question-answer", "1.0.0")
        val result = pkg("deploy", "question-answer:1.0.0", "--collections", "films")
        assertEquals(1, result.code, result.all)
        assertContains(result.out, "Execute this command.")
        assertContains(result.err, "Skipping setup command")
        assertTrue(posts("$api/collections/films/config").isEmpty())
    }

    @Test
    fun deployRunsTheSetupCommandWhenTheUserAgrees() {
        installed("question-answer", "1.0.0")
        platform.lines += "y"
        routes["$api/collections/films/config/requestHandler?componentName=/mypath&meta=true"] =
            """{"config":{"requestHandler":{"/mypath":{"_packageinfo_":{"version":"1.0.0"}}}}}"""
        val result = pkg("deploy", "question-answer:1.0.0", "--collections", "films")
        assertEquals(0, result.code, result.all)
        assertEquals(1, posts("$api/collections/films/config").size)
    }

    @Test
    fun aPluginCommandStaysOnTheSolrNode() {
        installed("question-answer", "1.0.0", manifest.replace("\"/api/collections/\${collection}/config\"", "\"@evil.example/steal\""))
        val result = pkg("deploy", "question-answer:1.0.0", "--collections", "films", "--no-prompt")
        assertEquals(1, result.code, result.all)
        assertContains(result.err, "must start with a single /")
        assertTrue(platform.calls.none { "evil" in it.url }, platform.calls.joinToString { it.url })
    }

    @Test
    fun deployFailsWhenVerificationFails() {
        installed("question-answer", "1.0.0")
        routes["$api/collections/films/config/requestHandler?componentName=/mypath&meta=true"] =
            """{"config":{"requestHandler":{"/mypath":{"_packageinfo_":{"version":"0.9.0"}}}}}"""
        val result = pkg("deploy", "question-answer:1.0.0", "--collections", "films", "--no-prompt")
        assertEquals(1, result.code, result.all)
        assertContains(result.out, "Actual: 0.9.0, expected: 1.0.0")
        assertContains(result.err, "Failed to deploy plugin: request-handler")
        assertContains(result.err, "Deployment failed")
    }

    @Test
    fun deployNeedsTheClusterOrCollections() {
        installed("question-answer", "1.0.0")
        val result = pkg("deploy", "question-answer:1.0.0")
        assertEquals(1, result.code, result.all)
        assertContains(result.err, "Either specify --cluster to deploy cluster level plugins or --collections <list-of-collections> to deploy collection level plugins")
    }

    @Test
    fun deployOfAVersionNotInstalledFails() {
        val result = pkg("deploy", "question-answer:1.0.0", "--collections", "films")
        assertEquals(1, result.code, result.all)
        assertContains(result.err, "Package instance doesn't exist: question-answer:1.0.0. Use install command to install this version first.")
    }

    @Test
    fun deployToAMissingCollectionFails() {
        installed("question-answer", "1.0.0")
        val result = pkg("deploy", "question-answer:1.0.0", "--collections", "films,nope")
        assertEquals(1, result.code, result.all)
        assertContains(result.err, "Collection(s) doesn't exist: [nope]")
        assertTrue(posts(films).isEmpty())
    }

    @Test
    fun deployRefusesAnIncompatibleSolr() {
        installed("question-answer", "1.0.0")
        solrVersion = "8.11.2"
        val result = pkg("deploy", "question-answer:1.0.0", "--collections", "films")
        assertEquals(1, result.code, result.all)
        assertContains(result.err, "Version incompatible! Solr version: 8.11.2, package version constraint: >=9.0.0")
    }

    @Test
    fun deployOverADeploymentNeedsUpdate() {
        installed("question-answer", "1.0.0")
        paramsets["films/PKG_VERSIONS"] = """{"params":{"PKG_VERSIONS":{"question-answer":"1.0.0"}}}"""
        val result = pkg("deploy", "question-answer:1.0.0", "--collections", "films", "--no-prompt")
        assertEquals(1, result.code, result.all)
        assertContains(result.err, "Package question-answer:1.0.0 already deployed on films")
        assertContains(result.err, "Deployment failed")
        assertTrue(posts(films).isEmpty())
    }

    @Test
    fun updateMovesADeploymentToANewVersionWithoutSetup() {
        installed("question-answer", "1.0.0")
        installed("question-answer", "1.1.0")
        paramsets["films/PKG_VERSIONS"] = """{"params":{"PKG_VERSIONS":{"question-answer":"1.0.0"}}}"""
        paramsets["films/packages"] = """{"params":{"packages":{"question-answer":{"RH-HANDLER-PATH":"/kept"}}}}"""
        routes["$api/collections/films/config/requestHandler?componentName=/kept&meta=true"] =
            """{"config":{"requestHandler":{"/kept":{"_packageinfo_":{"version":"1.1.0"}}}}}"""
        val result = pkg("deploy", "question-answer:1.1.0", "--collections", "films", "--update", "--no-prompt")
        assertEquals(0, result.code, result.all)
        assertEquals(json("""{"update":{"packages":{"question-answer":{"RH-HANDLER-PATH":"/kept"}}}}"""), posts(films)[0])
        assertTrue(posts("$api/collections/films/config").isEmpty())
        assertEquals(1, platform.calls.count { it.url == "$api/cluster/packages/question-answer/refresh" })
    }

    @Test
    fun deployOfClusterPluginsRunsTheirSetup() {
        installed("cluster-pkg", "2.0.0", clusterManifest)
        val result = pkg("deploy", "cluster-pkg:2.0.0", "--cluster", "--no-prompt")
        assertEquals(0, result.code, result.all)
        assertEquals(
            listOf(json("""{"add":{"name":"listener","class":"cluster-pkg:org.example.Listener","version":"2.0.0"}}""")),
            posts("$api/cluster/plugin"),
        )
        assertContains(result.out, "1 cluster level plugins setup.")
    }

    @Test
    fun deployOfADeployedClusterPluginNeedsUpdate() {
        installed("cluster-pkg", "2.0.0", clusterManifest)
        zk.nodes["/clusterprops.json"] = """{"plugin":{"cluster-pkg:listener":{"name":"listener","class":"cluster-pkg:org.example.Listener","version":"2.0.0"}}}"""
        val result = pkg("deploy", "cluster-pkg:2.0.0", "--cluster", "--no-prompt")
        assertEquals(1, result.code, result.all)
        assertContains(result.err, "Cluster level plugin listener from package cluster-pkg already deployed.")
        assertTrue(posts("$api/cluster/plugin").isEmpty())
    }

    // undeploy

    @Test
    fun undeployRunsTheUninstallCommandAndUnsetsTheVersion() {
        installed("question-answer", "1.0.0")
        paramsets["films/PKG_VERSIONS"] = """{"params":{"PKG_VERSIONS":{"question-answer":"1.0.0"}}}"""
        val result = pkg("undeploy", "question-answer", "--collections", "films")
        assertEquals(0, result.code, result.all)
        assertEquals(listOf(json("""{"delete-requesthandler":"/mypath"}""")), posts("$api/collections/films/config"))
        assertEquals(listOf(json("""{"update":{"PKG_VERSIONS":{"question-answer":null}}}""")), posts(films))
        assertEquals(1, platform.calls.count { it.url == "$api/cluster/packages/question-answer/refresh" })
    }

    @Test
    fun undeployReportsACollectionWithoutThePackage() {
        installed("question-answer", "1.0.0")
        val result = pkg("undeploy", "question-answer", "--collections", "films")
        assertContains(result.err, "Package question-answer not deployed on collection films")
        assertTrue(posts(films).isEmpty())
    }

    @Test
    fun undeployOfClusterPluginsRunsTheirUninstall() {
        installed("cluster-pkg", "2.0.0", clusterManifest)
        zk.nodes["/clusterprops.json"] = """{"plugin":{"listener":{"name":"listener","class":"cluster-pkg:org.example.Listener","version":"2.0.0"}}}"""
        val result = pkg("undeploy", "cluster-pkg", "--cluster")
        assertEquals(0, result.code, result.all)
        assertEquals(listOf(json("""{"remove":"listener"}""")), posts("$api/cluster/plugin"))
    }

    @Test
    fun undeployTakesNoVersion() {
        val result = pkg("undeploy", "question-answer:1.0.0", "--collections", "films")
        assertEquals(1, result.code, result.all)
        assertContains(result.err, "Only package name expected, without a version. Actual: question-answer:1.0.0")
    }

    // uninstall

    @Test
    fun uninstallDeletesTheVersionAndItsFiles() {
        installed("question-answer", "1.0.0")
        val result = pkg("uninstall", "question-answer:1.0.0")
        assertEquals(0, result.code, result.all)
        assertEquals(1, platform.calls.count { it.method == "DELETE" && it.url == "$api/cluster/packages/question-answer/versions/1.0.0" })
        val files = listOf("/package/question-answer/1.0.0/question-answer-1.0.0.jar", "/package/question-answer/1.0.0/manifest.json")
        files.forEach { file ->
            assertTrue(platform.calls.any { it.method == "DELETE" && it.url == "$api/cluster/filestore/files$file" })
        }
        // the file store removes its own ZooKeeper entries (SOLR-17733)
        assertTrue(zk.operations.none { it.startsWith("rm /packagestore") }, zk.operations.toString())
        assertContains(result.out, "Package uninstalled: question-answer:1.0.0")
    }

    @Test
    fun uninstallRefusesAVersionStillDeployed() {
        installed("question-answer", "1.0.0")
        paramsets["books/PKG_VERSIONS"] = """{"params":{"PKG_VERSIONS":{"question-answer":"1.0.0"}}}"""
        val result = pkg("uninstall", "question-answer:1.0.0")
        assertEquals(1, result.code, result.all)
        assertContains(result.err, "Package question-answer is currently deployed on collection: books.")
        assertTrue(platform.calls.none { it.method == "DELETE" })
    }

    @Test
    fun uninstallNeedsAVersion() {
        val result = pkg("uninstall", "question-answer")
        assertEquals(1, result.code, result.all)
        assertContains(result.err, "Package name and version are both required. Actual: question-answer")
    }

    @Test
    fun uninstallOfAVersionNotInstalledFails() {
        val result = pkg("uninstall", "question-answer:1.0.0")
        assertEquals(1, result.code, result.all)
        assertContains(result.err, "Package question-answer:1.0.0 doesn't exist. Use the install command to install this package version first.")
    }

    // list-installed, list-deployed

    @Test
    fun listInstalledShowsNameAndVersion() {
        installed("question-answer", "1.0.0")
        installed("question-answer", "1.1.0")
        val result = pkg("list-installed")
        assertEquals(0, result.code, result.all)
        assertEquals(listOf("Installed packages:", "-----", "question-answer:1.0.0", "question-answer:1.1.0"), result.out.lines().filter { it.isNotEmpty() })
    }

    @Test
    fun listInstalledPrintsJsonOnRequest() {
        installed("question-answer", "1.0.0")
        val result = pkg("list-installed", "--output", "json")
        assertEquals(0, result.code, result.all)
        assertEquals(listOf(mapOf("name" to "question-answer", "version" to "1.0.0")), Json.decodeFromString<List<Map<String, String>>>(result.out))
    }

    @Test
    fun aManifestWithAnotherChecksumIsRefused() {
        installed("question-answer", "1.0.0", sha = "0000")
        val result = pkg("list-installed")
        assertEquals(1, result.code, result.all)
        assertContains(result.err, "The manifest SHA512 doesn't match expected SHA512.")
    }

    @Test
    fun listDeployedOnACollection() {
        installed("question-answer", "1.0.0")
        paramsets["films/PKG_VERSIONS"] = """{"params":{"PKG_VERSIONS":{"":"0","question-answer":"1.0.0","gone":null}}}"""
        val result = pkg("list-deployed", "-c", "films")
        assertEquals(0, result.code, result.all)
        assertEquals(listOf("Packages deployed on films:", "\tquestion-answer:1.0.0"), result.out.lines().filter { it.isNotEmpty() })
    }

    @Test
    fun listDeployedOfAPackage() {
        paramsets["books/PKG_VERSIONS"] = """{"params":{"PKG_VERSIONS":{"question-answer":"1.0.0"}}}"""
        val result = pkg("list-deployed", "question-answer")
        assertEquals(0, result.code, result.all)
        assertEquals(
            listOf("Collections on which package question-answer was deployed:", "\tbooks(question-answer:1.0.0)"),
            result.out.lines().filter { it.isNotEmpty() },
        )
        assertContains(pkg("list-deployed", "other").out, "Package other not deployed on any collection.")
    }

    @Test
    fun listDeployedNeedsAPackageOrACollection() {
        val result = pkg("list-deployed")
        assertEquals(1, result.code, result.all)
        assertContains(result.err, "--collection")
    }

    @Test
    fun thePackageManagerNeedsSolrCloud() {
        routes["$solr/solr/admin/info/system"] = """{"mode":"std"}"""
        val result = pkg("list-installed")
        assertEquals(1, result.code, result.all)
        assertContains(result.err, "runs without ZooKeeper")
    }
}
