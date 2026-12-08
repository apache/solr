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

import com.github.ajalt.clikt.command.SuspendingCliktCommand
import com.github.ajalt.clikt.core.CliktError
import com.github.ajalt.clikt.core.Context
import com.github.ajalt.clikt.core.UsageError
import com.github.ajalt.clikt.parameters.arguments.argument
import com.github.ajalt.clikt.parameters.arguments.help
import com.github.ajalt.clikt.parameters.groups.provideDelegate
import com.github.ajalt.clikt.parameters.options.flag
import com.github.ajalt.clikt.parameters.options.help
import com.github.ajalt.clikt.parameters.options.option
import com.github.ajalt.clikt.parameters.types.choice
import kotlin.time.Duration.Companion.seconds
import kotlinx.coroutines.delay
import kotlinx.io.files.Path
import kotlinx.io.files.SystemFileSystem
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import org.apache.solr.cli.EchoUtils.debug
import org.apache.solr.cli.EchoUtils.err
import org.apache.solr.cli.EchoUtils.info
import org.apache.solr.cli.EchoUtils.success
import org.apache.solr.cli.EchoUtils.warn
import org.apache.solr.cli.auth.writeOwnerOnly
import org.apache.solr.cli.example.SecureExample
import org.apache.solr.cli.instance.InstanceStopper
import org.apache.solr.cli.instance.PidFiles
import org.apache.solr.cli.instance.stopSignal
import org.apache.solr.cli.utils.deleteRecursively
import org.apache.solr.cli.collections.Collections
import org.apache.solr.cli.collections.Configsets
import org.apache.solr.cli.collections.Cores
import org.apache.solr.cli.collections.configsetDir
import org.apache.solr.cli.collections.Documents
import org.apache.solr.cli.domain.SolrMode
import org.apache.solr.cli.example.FilmsSchema
import org.apache.solr.cli.example.Prompter
import org.apache.solr.cli.http.SolrApiException
import org.apache.solr.cli.http.SolrHttpClient
import org.apache.solr.cli.instance.InstanceOptions
import org.apache.solr.cli.platform.PlatformServices
import org.apache.solr.cli.platform.platform
import org.apache.solr.cli.settings.SettingKeys
import org.apache.solr.cli.settings.cliSettings
import org.apache.solr.cli.settings.settings
import org.apache.solr.cli.start.NodeLauncher
import org.apache.solr.cli.start.NodeStart
import org.apache.solr.cli.start.StartOptions
import org.apache.solr.cli.utils.SolrJson
import org.apache.solr.cli.utils.copyDirectory
import org.apache.solr.cli.utils.copyFile
import org.apache.solr.cli.utils.readBytes
import org.apache.solr.cli.utils.zipDirectory

/** Starts one of the bundled examples: Solr nodes plus a collection, with example data for some. */
internal class ExampleCommand : SuspendingCliktCommand(name = "example") {

    override fun help(context: Context) = "Start Solr with one of the bundled examples."

    override fun helpEpilog(context: Context) =
        "Examples: 'solr start example cloud' runs an interactive session to set up a local SolrCloud cluster; " +
            "'solr start example techproducts' starts one node with the techproducts collection and its documents."

    private val example by argument("name")
        .choice(*EXAMPLES)
        .help(
            "cloud: SolrCloud cluster on this machine; secure: two HTTPS nodes with authentication and ZooKeeper ACLs; " +
                "techproducts: Solr's core features with sample data; " +
                "schemaless: schema inferred while indexing; films: _default configset with fields added through the API.",
        )

    private val instance by InstanceOptions(
        settings = { settings() },
        defaultInstallDir = { platform().defaultInstallDir?.let(::Path) },
    )

    private val options by StartOptions()

    private val noPrompt by option("--no-prompt")
        .flag()
        .help("Don't prompt for input; accept all defaults when running examples that accept user input.")

    private val scriptInputs by option("--script-inputs", metavar = "values")
        .help("Comma-separated answers to the prompts of the cloud example, such as: --script-inputs 1,8983,gettingstarted,2,2,_default.")

    private val exampleDirOption by option("--example-dir", metavar = "dir")
        .help("Directory with the example data; defaults to the example directory next to the server directory.")

    private lateinit var platform: PlatformServices
    private lateinit var launcher: NodeLauncher
    private lateinit var serverDir: Path
    private lateinit var exampleDir: Path

    override suspend fun run() {
        if (noPrompt && scriptInputs != null) {
            throw UsageError(
                "Cannot use both --no-prompt and --script-inputs options together. " +
                    "Use --no-prompt to accept defaults, or --script-inputs to provide specific values.",
            )
        }
        platform = platform()
        launcher = NodeLauncher(this, platform, cliSettings().env, options.verbose)
        launcher.checkPrivileges(options.force)
        if (options.foreground) warn("Foreground mode (--foreground) is not supported when running examples.")

        val base = instance.context(options.overrides())
        serverDir = base.serverDir?.let(::absolute)
            ?: throw CliktError("No Solr installation found. Point --install-dir or SOLR_INSTALL_DIR to a Solr distribution.")
        if (!isDirectory(serverDir)) throw CliktError("Solr server directory $serverDir not found!")
        exampleDir = resolveExampleDir()
        val port = base.port
        if (port !in MIN_PORT..MAX_PORT) throw CliktError("Choose a port between $MIN_PORT and $MAX_PORT.")
        if (example == "secure") checkSecureOptions()
        val solrHome = resolveSolrHome()

        debug(options.verbose) { "Running with server dir $serverDir, example dir $exampleDir, Solr home $solrHome" }
        when (example) {
            "cloud" -> runCloudExample(solrHome, port)
            "secure" -> runSecureExample(solrHome, port)
            else -> runExample(solrHome, port)
        }
    }

    private fun resolveExampleDir(): Path {
        val given = exampleDirOption
        val dir = absolute(given?.let(::Path) ?: Path(requireNotNull(serverDir.parent), "example"))
        if (isDirectory(dir)) return dir
        throw CliktError(
            if (given != null) {
                "Value of --example-dir option is invalid! $dir is not a directory!"
            } else {
                "The default example directory $dir does not exist or is not a directory. This is expected when " +
                    "using the slim Solr distribution, which does not include examples. Use the full Solr " +
                    "distribution to run examples, or check that your full installation is complete."
            },
        )
    }

    private fun resolveSolrHome(): Path {
        val given = instance.effectiveSettings(options.overrides()).getOrNull(SettingKeys.HOME)
        val home = when {
            given != null -> absolute(Path(given)).also { if (example == "secure") SystemFileSystem.createDirectories(it) }
            example == "cloud" || example == "secure" -> Path(exampleDir, example).also { SystemFileSystem.createDirectories(it) }
            else -> Path(serverDir, "solr")
        }
        if (!isDirectory(home)) throw CliktError("Value of --solr-home option is invalid! $home is not a directory!")
        return home
    }
    private fun client() = instance.effectiveSettings(options.overrides()).let { SolrHttpClient(platform.httpEngine(it), it) }

    private fun nodeUrl(port: Int, extraSettings: Map<String, String> = emptyMap()): String {
        val scheme = if (instance.effectiveSettings(options.overrides() + extraSettings)[SettingKeys.SSL_ENABLED]) "https" else "http"
        return "$scheme://${options.host ?: "localhost"}:$port/solr"
    }

    // ---- techproducts, schemaless, films

    private suspend fun runExample(solrHome: Path, port: Int) {
        val collection = if (example == "schemaless") "gettingstarted" else example
        val configset = if (example == "techproducts") "sample_techproducts_configs" else "_default"
        val mode = options.mode
        val extraJvm = if (example == "techproducts") TECHPRODUCTS_JVM_OPTS else emptyList()
        val url = startNode(solrHome, port, options.zkHost, mode, extraJvm)

        client().use { client ->
            val exists = if (mode.isCloud) Collections(client, url).exists(collection) else Cores(client, url).exists(collection)
            if (exists) {
                warn(
                    "\nWARNING: ${if (mode.isCloud) "Collection" else "Core"} '$collection' already exists, " +
                        "which may make starting this example not work well!",
                )
                info("You may want to run 'bin/solr delete -c $collection --delete-config' first before running the example to ensure a fresh state.")
                return
            }
            if (mode.isCloud) {
                createCollection(client, url, collection, configset, shards = 1, replicas = 1)
            } else {
                createCore(client, url, collection, configset)
            }
            when (example) {
                "techproducts" -> indexTechproducts(client, url, collection)
                "films" -> setUpFilms(client, url, collection)
            }
        }
        success("\nSolr $example example launched successfully. Direct your Web browser to $url to visit the Solr Admin UI")
    }

    private suspend fun indexTechproducts(client: SolrHttpClient, url: String, collection: String) {
        val docs = Path(exampleDir, "exampledocs")
        if (!isDirectory(docs)) {
            info("exampledocs directory not found, skipping indexing step for the techproducts example")
            return
        }
        info("Indexing tech product example docs from $docs")
        val documents = Documents(client, url)
        val files = SystemFileSystem.list(docs).filter { it.name.endsWith(".xml") }.sortedBy { it.name }
        files.forEach { documents.post(collection, readBytes(it), "application/xml") }
        documents.commit(collection)
        info("${files.size} files indexed.")
    }

    private suspend fun setUpFilms(client: SolrHttpClient, url: String, collection: String) {
        info("Adding dense vector field type to films schema")
        client.post("$url/$collection/schema", FilmsSchema.FIELD_TYPE)
        info("Adding name, genre, directed_by, initial_release_date, and film_vector fields to films schema")
        client.post("$url/$collection/schema", FilmsSchema.FIELDS)
        info("Adding paramsets \"algo\" and \"algo_b\" to films configuration for relevancy tuning")
        client.post("$url/$collection/config/params", FilmsSchema.PARAMS)
        val films = Path(exampleDir, "films", "films.json")
        info("Indexing films example docs from $films")
        val documents = Documents(client, url)
        documents.post(collection, readBytes(films).decodeToString(), "application/json")
        documents.commit(collection)
    }

    // ---- cloud

    private suspend fun runCloudExample(solrHome: Path, basePort: Int) {
        val prompter = when {
            scriptInputs != null -> Prompter({ info(it) }, scriptInputs!!.split(','), { null })
            !noPrompt -> Prompter({ info(it) }, null, ::readlnOrNull)
            else -> null
        }
        val ports = if (basePort == DEFAULT_PORT) DEFAULT_CLOUD_PORTS.toMutableList() else MutableList(4) { basePort + it }

        info("\nWelcome to the SolrCloud example!\n")
        var nodes = 2
        if (prompter != null) {
            if (scriptInputs == null) info("This interactive session will help you launch a SolrCloud cluster on your local workstation.")
            nodes = prompter.askInt(
                "To begin, how many Solr nodes would you like to run in your local cluster? (specify 1-4 nodes) [2]: ",
                "a number",
                default = 2,
                min = 1,
                max = 4,
            )
            info("Ok, let's start up $nodes Solr nodes for your example SolrCloud cluster.")
            for (n in 0 until nodes) {
                var port = prompter.askInt("Please enter the port for node${n + 1} [${ports[n]}]: ", "a port for node ${n + 1}", ports[n])
                var attempts = 0
                while (platform.isPortInUse(port)) {
                    if (++attempts > MAX_PORT_ATTEMPTS) throw CliktError("Port $port is already being used by another process.")
                    port = prompter.askInt(
                        "Oops! Looks like port $port is already being used by another process. Please choose a different port.",
                        "a port for node ${n + 1}",
                        ports[n],
                    )
                }
                ports[n] = port
                debug(options.verbose) { "Using port $port for node ${n + 1}" }
            }
        } else {
            info("Starting up $nodes Solr nodes for your example SolrCloud cluster.\n")
        }

        val node1 = setUpNodeHome(solrHome, "node1")
        for (n in 2..nodes) {
            val nodeDir = Path(solrHome, "node$n")
            if (!isDirectory(nodeDir)) {
                info("Cloning $node1 into\n   $nodeDir")
                copyDirectory(node1, nodeDir)
            } else {
                info("$nodeDir already exists.")
            }
        }

        val zkHost = options.zkHost
        val url = startNode(Path(node1, "solr"), ports[0], zkHost, SolrMode.Cloud, ownLogs = true)
        val clusterZk = zkHost ?: "localhost:${ports[0] + EMBEDDED_ZK_OFFSET}"
        for (n in 1 until nodes) startNode(Path(solrHome, "node${n + 1}", "solr"), ports[n], clusterZk, SolrMode.Cloud, ownLogs = true)

        client().use { client ->
            waitForLiveNodes(client, url, nodes)
            createCloudCollection(client, url, nodes, prompter)
        }
        success("\n\nSolrCloud example running, please visit: $url \n")
    }

    /** Creates `<parent>/<name>/solr` with the server's solr.xml and zoo.cfg; returns `<parent>/<name>`. */
    private fun setUpNodeHome(parent: Path, name: String): Path {
        val solrXml = Path(serverDir, "solr", "solr.xml")
        val zooCfg = Path(serverDir, "solr", "zoo.cfg")
        listOf(solrXml, zooCfg).forEach {
            if (!SystemFileSystem.exists(it)) throw CliktError("Value of --server-dir option is invalid! $it not found!")
        }
        val home = Path(parent, name, "solr")
        if (!isDirectory(home)) {
            info("Creating Solr home directory $home")
            SystemFileSystem.createDirectories(home)
        } else {
            info("Solr home directory $home already exists.")
        }
        listOf(solrXml, zooCfg).forEach { source ->
            val target = Path(home, source.name)
            if (!SystemFileSystem.exists(target)) copyFile(source, target)
        }
        return Path(parent, name)
    }

    private suspend fun waitForLiveNodes(client: SolrHttpClient, url: String, nodes: Int) {
        val collections = Collections(client, url)
        try {
            var live = collections.liveNodes().size
            var waited = 0
            while (live < nodes && waited < LIVE_NODES_WAIT_SECONDS) {
                info("\nWaiting up to $LIVE_NODES_WAIT_SECONDS seconds to see ${nodes - live} more nodes join the SolrCloud cluster ...")
                delay(LIVE_NODES_POLL_SECONDS.seconds)
                waited += LIVE_NODES_POLL_SECONDS
                live = collections.liveNodes().size
            }
            if (live < nodes) {
                warn(
                    "\nWARNING: Only $live of $nodes are active in the cluster after $LIVE_NODES_WAIT_SECONDS seconds! " +
                        "Please check the solr.log for each node to look for errors.\n",
                )
            }
        } catch (e: SolrApiException) {
            err(message = "Failed to see if $nodes joined the SolrCloud cluster due to: ${e.message}")
        }
    }

    private suspend fun createCloudCollection(client: SolrHttpClient, url: String, nodes: Int, prompter: Prompter?) {
        var name = "gettingstarted"
        var shards = 2
        var replicas = 2
        var config = "_default"
        val collections = Collections(client, url)
        if (prompter != null) {
            info("\nNow let's create a new collection for indexing documents in your $nodes-node cluster.")
            while (true) {
                name = prompter.ask("Please provide a name for your new collection: [$name] ", name)!!
                if (!collections.exists(name)) break
                info("\nCollection '$name' already exists!")
                val reuse = prompter.askInt(
                    "Do you want to re-use the existing collection or create a new one? Enter 1 to reuse, 2 to create new [1]: ",
                    "a 1 or 2",
                    default = 1,
                    min = 1,
                    max = 2,
                )
                if (reuse == 1) return
            }
            shards = prompter.askInt("How many shards would you like to split $name into? [2]", "a shard count", 2, 1, 4)
            replicas = prompter.askInt("How many replicas per shard would you like to create? [2] ", "a replication factor", 2, 1, 4)
            info("Please choose a configuration for the $name collection, available options are:")
            val choices = "_default or sample_techproducts_configs [$config] "
            config = prompter.ask(choices, config)!!
            var attempts = 0
            while (configsetDir(config) == null) {
                if (++attempts > MAX_PORT_ATTEMPTS) throw CliktError("$config is not a valid configuration directory!")
                info("$config is not a valid configuration directory! Please choose a configuration for the $name collection, available options are:")
                config = prompter.ask(choices, "_default")!!
            }
        } else if (collections.exists(name)) {
            info("\nCollection '$name' already exists! Skipping collection creation step.")
            return
        }
        createCollection(client, url, name, config, shards, replicas)
    }

    // ---- secure

    /** The secure example runs its own nodes in one way only; options that would change that are refused. */
    private fun checkSecureOptions() {
        val settings = instance.effectiveSettings(options.overrides())
        if (!options.mode.isCloud || settings.getOrNull(SettingKeys.ZK_HOST) != null) {
            throw CliktError("The secure example requires its own embedded ZooKeeper in SolrCloud mode.")
        }
        val unsupported = buildList {
            if (options.host != null) add("--host")
            if (options.jvmArguments().isNotEmpty()) add("--jvm-opts and -D")
            if (options.jettyArguments().isNotEmpty()) add("--jetty-config")
            if (scriptInputs != null) add("--script-inputs")
            if (settings.getOrNull(SettingKeys.DATA_HOME) != null) add("SOLR_DATA_HOME")
        }
        if (unsupported.isNotEmpty()) {
            throw UsageError(
                "The secure example does not support ${unsupported.joinToString()}; " +
                    "it supports --solr-home, -p, --no-prompt, -m and --force.",
            )
        }
    }

    /**
     * Two HTTPS nodes, the first with the embedded ZooKeeper, with basic authentication and
     * ZooKeeper digest ACLs from the start, and the techproducts collection with one shard per node:
     * the end state of the Securing Solr tutorial.
     */
    private suspend fun runSecureExample(home: Path, port: Int) {
        // the example deletes its directory: only what an earlier run leaves there may be in it
        val foreign = SystemFileSystem.list(home).map { it.name }.filterNot { it in SECURE_HOME_ENTRIES || PID_FILE.matches(it) }
        if (foreign.isNotEmpty()) {
            throw CliktError(
                "$home holds ${foreign.sorted().joinToString()}, which the secure example did not create; it deletes and " +
                    "recreates its directory. Choose a new or empty directory with --solr-home.",
            )
        }
        val password = SecureExample.password()
        val tls = Path(home, "tls")
        val settings = SecureExample.settings(home, password)
        val zkHost = "localhost:${port + EMBEDDED_ZK_OFFSET}"
        info("Generated password: $password (used for the key and trust stores and all basic-auth/ZooKeeper demonstration accounts below).")
        info("ZooKeeper is protected by digest ACLs; its transport remains plaintext on loopback.")
        if (!noPrompt) {
            info("Press Enter to delete and recreate $home, or Ctrl-C to cancel: ", trailingNewline = false)
            platform.readLine()
        }

        stopSecureNodes(home, port)
        info("Resetting the secure example in $home")
        deleteRecursively(home)
        SystemFileSystem.createDirectories(home)
        val nodes = listOf("node1", "node2").map { setUpNodeHome(home, it) }

        info("\nGenerating a self-signed certificate and PKCS12 key and trust stores in $tls")
        SystemFileSystem.createDirectories(tls)
        info(platform.createSelfSignedStores(tls.toString(), password))
        writeOwnerOnly(Path(tls, SecureExample.ZK_CREDENTIALS).toString(), SecureExample.zkCredentials(password))
        writeOwnerOnly(Path(tls, SecureExample.CLIENT_CONFIG).toString(), SecureExample.clientConfig(password))
        val config = Path(tls, SecureExample.CONFIG)
        writeOwnerOnly(config.toString(), SecureExample.config(settings))

        val url = "https://localhost:$port/solr"
        var ready = false
        try {
            startNode(Path(nodes[0], "solr"), port, null, SolrMode.Cloud, ownLogs = true, extraSettings = settings)
            info("\nEnabling basic authentication for the accounts admin, index and search")
            val zkSettings = instance.effectiveSettings(options.overrides() + settings)
            platform.zkClient(
                zkHost,
                zkSettings[SettingKeys.ZK_CLIENT_TIMEOUT_MS],
                credsAndAcls = zkSettings.getOrNull(SettingKeys.ZK_CREDS_AND_ACLS).orEmpty(),
            ).use { zk ->
                zk.write(SECURITY_JSON, SecureExample.securityJson(password).encodeToByteArray())
                // the nodes create their znodes with the digest ACLs, but the root predates them
                zk.updateAcls("/")
            }
            // ACLs follow the accounts known to the client: with the admin alone, zk-readonly loses security.json
            val adminOnly = zkSettings.getOrNull(SettingKeys.ZK_CREDS_AND_ACLS).orEmpty()
                .filterNot { it.startsWith("-DzkDigestCredentialsFile=") } +
                listOf("-DzkDigestUsername=zk-admin", "-DzkDigestPassword=$password")
            platform.zkClient(zkHost, zkSettings[SettingKeys.ZK_CLIENT_TIMEOUT_MS], credsAndAcls = adminOnly)
                .use { it.updateAcls(SECURITY_JSON) }
            startNode(Path(nodes[1], "solr"), port + 1, zkHost, SolrMode.Cloud, ownLogs = true, extraSettings = settings)

            secureClient(settings, "admin:$password").use { admin ->
                waitForLiveNodes(admin, url, 2)
                createCollection(admin, url, TECHPRODUCTS, "sample_techproducts_configs", shards = 2, replicas = 1)
            }
            secureClient(settings, "index:$password").use { indexTechproducts(it, url, TECHPRODUCTS) }
            secureClient(settings, "search:$password").use { search ->
                for (nodePort in listOf(port, port + 1)) awaitSearchable(search, "https://localhost:$nodePort")
            }
            ready = true
        } finally {
            if (!ready) {
                err(
                    message = "Setup failed. See solr.log in ${Path(nodes[0], "logs")} and ${Path(nodes[1], "logs")}. " +
                        "Run the secure example again to reset it and retry.",
                )
                stopSecureNodes(home, port)
            }
        }

        success("\n\nTwo-node secure example is ready: https://localhost:$port/solr/ and https://localhost:${port + 1}/solr/")
        info("HTTP accounts: admin (administration), index (indexing/search), search (search only). Password: $password.")
        info("ZooKeeper accounts: zk-admin (all), zk-readonly (metadata read only). Password: $password.")
        info("Configuration: $config")
        info("Check status: SOLR_CONFIG='$config' bin/solr status")
        info("Stop nodes: SOLR_CONFIG='$config' bin/solr stop --all")
        info("See the Securing Solr tutorial for the individual commands and inter-node trust exercise.")
    }

    private fun secureClient(settings: Map<String, String>, credentials: String) =
        instance.effectiveSettings(options.overrides() + settings + (SettingKeys.CREDENTIALS.key to credentials))
            .let { SolrHttpClient(platform.httpEngine(it), it) }

    /** Waits until the node at [baseUrl] answers a search of techproducts across both shards. */
    private suspend fun awaitSearchable(client: SolrHttpClient, baseUrl: String) {
        val select = "$baseUrl/api/collections/$TECHPRODUCTS/select?q=*:*&rows=0&shards.tolerant=false"
        var waited = 0
        while (true) {
            try {
                client.get(select)
                return
            } catch (e: SolrApiException) {
                if (waited >= SEARCH_WAIT_SECONDS) throw CliktError("$TECHPRODUCTS does not answer searches at $baseUrl: ${e.message}")
            }
            delay(1.seconds)
            waited++
        }
    }

    /** Stops the nodes an earlier run of the secure example left in [home]; nothing else on their ports. */
    private suspend fun stopSecureNodes(home: Path, port: Int) {
        val pidFiles = PidFiles(home)
        val stopper = InstanceStopper(platform.processes, stopSignal())
        val settings = instance.effectiveSettings(options.overrides())
        for (nodePort in listOf(port + 1, port)) {
            val pid = pidFiles.verifiedPid(nodePort, platform.processes) ?: continue
            info("Stopping the secure example's node on port $nodePort")
            stopper.stop(pid, nodePort - STOP_PORT_OFFSET, settings[SettingKeys.STOP_KEY], settings[SettingKeys.STOP_WAIT_SECONDS].seconds)
            pidFiles.delete(nodePort)
        }
    }

    // ---- shared

    /**
     * Starts a node with [solrHome] on [port] unless the same node already runs there, and returns
     * its URL.
     */
    private suspend fun startNode(
        solrHome: Path,
        port: Int,
        zkHost: String?,
        mode: SolrMode,
        extraJvm: List<String> = emptyList(),
        ownLogs: Boolean = false,
        extraSettings: Map<String, String> = emptyMap(),
    ): String {
        val url = nodeUrl(port, extraSettings)
        if (alreadyRunning(url, port, solrHome)) return url
        info("\nStarting up Solr on port $port with Solr home $solrHome")
        val overrides = options.overrides() - SettingKeys.ZK_HOST.key + extraSettings + buildMap {
            put(SettingKeys.HOME.key, solrHome.toString())
            put(SettingKeys.PORT.key, port.toString())
            zkHost?.let { put(SettingKeys.ZK_HOST.key, it) }
            // nodes of one machine must not share solr.log
            if (ownLogs) put(SettingKeys.LOGS_DIR.key, absolute(Path(solrHome, "..", "logs")).toString())
        }
        val (context, layout) = launcher.resolve(instance.context(overrides))
        launcher.start(
            NodeStart(
                settings = instance.effectiveSettings(overrides + layout),
                context = context,
                mode = mode,
                jvmArguments = extraJvm + options.jvmArguments(),
                jettyArguments = options.jettyArguments(),
                checkUserLimits = false,
            ),
        )
        return url
    }

    /** Whether [port] is taken by a Solr with [solrHome]; any other use of the port is an error. */
    private suspend fun alreadyRunning(url: String, port: Int, solrHome: Path): Boolean {
        if (!platform.isPortInUse(port)) return false
        val home = try {
            client().use { SolrJson.parseToJsonElement(it.get("$url/admin/info/system").body).jsonObject["solr_home"]?.jsonPrimitive?.content }
        } catch (_: SolrApiException) {
            null
        }
        if (home != null && home.trimEnd('/', '\\') == solrHome.toString().trimEnd('/', '\\')) {
            info("Solr is already setup and running on port $port with Solr home $home.")
            info("If this is not the example node you are trying to start, please choose a different port.")
            return true
        }
        throw CliktError("Port $port is already being used by another process.")
    }

    private suspend fun createCollection(client: SolrHttpClient, url: String, name: String, config: String, shards: Int, replicas: Int) {
        val configsets = Configsets(client, url)
        if (name in configsets.list()) {
            info("Re-using existing configuration directory $name")
        } else {
            val dir = configsetDir(config) ?: throw CliktError("Specified configuration directory $config not found!")
            debug(options.verbose) { "Uploading $dir for config $name using the Configsets V2 API" }
            configsets.upload(name, zipDirectory(dir))
        }
        Collections(client, url).create(name, config = name, shards = shards, replicas = replicas)
        info("Created collection '$name' with $shards shard(s), $replicas replica(s) with config-set '$name'")
    }

    private suspend fun createCore(client: SolrHttpClient, url: String, name: String, config: String) {
        val confDir = configsetDir(config) ?: throw CliktError("Specified configuration directory $config not found!")
        val cores = Cores(client, url)
        val instanceDir = Path(cores.coreRoot(), name)
        if (!isDirectory(instanceDir)) {
            copyDirectory(confDir, Path(instanceDir, "conf"))
            debug(options.verbose) { "Copying configuration to new core instance directory:\n$instanceDir" }
        }
        cores.create(name, instanceDir = name)
        info("Created new core '$name'")
    }

    private fun configsetDir(config: String): Path? = configsetDir(config, serverDir)

    private fun absolute(path: Path) = Path(platform.absolutePath(path.toString()))

    private fun isDirectory(path: Path) = SystemFileSystem.metadataOrNull(path)?.isDirectory == true

    private companion object {
        val EXAMPLES = arrayOf("cloud", "secure", "techproducts", "schemaless", "films")
        const val DEFAULT_PORT = 8983
        val DEFAULT_CLOUD_PORTS = listOf(8983, 7574, 8984, 7575)
        const val EMBEDDED_ZK_OFFSET = 1000
        const val MIN_PORT = 1024
        const val MAX_PORT = 64_535
        const val MAX_PORT_ATTEMPTS = 3
        const val LIVE_NODES_WAIT_SECONDS = 10
        const val LIVE_NODES_POLL_SECONDS = 2
        const val SEARCH_WAIT_SECONDS = 30
        const val STOP_PORT_OFFSET = 1000
        const val SECURITY_JSON = "/security.json"
        const val TECHPRODUCTS = "techproducts"
        val SECURE_HOME_ENTRIES = setOf("tls", "node1", "node2")
        val PID_FILE = Regex("""solr-\d+\.pid""")
        val TECHPRODUCTS_JVM_OPTS = listOf(
            "-Dsolr.modules=clustering,extraction,langid,ltr,scripting,sql",
            "-Dsolr.ltr.enabled=true",
            "-Dsolr.clustering.enabled=true",
        )
    }
}
