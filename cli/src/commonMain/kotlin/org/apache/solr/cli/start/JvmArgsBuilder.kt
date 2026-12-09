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

package org.apache.solr.cli.start

import kotlinx.io.files.Path
import org.apache.solr.cli.domain.SolrMode
import org.apache.solr.cli.instance.InstanceContext
import org.apache.solr.cli.settings.SettingKeys
import org.apache.solr.cli.settings.Settings
import org.apache.solr.cli.settings.listItems

/** What the JVM that runs Solr tells about its environment. */
internal class JavaEnvironment(
    val majorVersion: Int,
    val tmpDir: String,
    val openJ9: Boolean = false,
)

/**
 * The command line of a Solr node.
 *
 * @property javaArgs arguments for the `java` executable, up to `-jar`
 * @property jettyArgs arguments for Jetty's `start.jar`
 * @property env variables the process needs on top of the CLI's own environment; credentials go
 * here, never into the arguments
 * @property files contents of files, by path, that are written readable by the owner only before
 * the launch; for secrets that Solr reads from a file
 */
internal class SolrLaunchPlan(
    val javaArgs: List<String>,
    val jettyArgs: List<String>,
    val env: Map<String, String>,
    val files: Map<String, String> = emptyMap(),
)

/**
 * Turns settings into the arguments a Solr node is started with: the replacement for the argument
 * assembly of `bin/solr`. Invalid combinations throw [IllegalArgumentException].
 */
internal class JvmArgsBuilder(
    private val settings: Settings,
    private val context: InstanceContext,
    private val mode: SolrMode,
    private val java: JavaEnvironment,
) {

    private val installDir = requireNotNull(context.installDir) { "The install directory is unknown" }.toString()
    private val serverDir = requireNotNull(context.serverDir) { "The server directory is unknown" }.toString()
    private val solrHome = requireNotNull(context.solrHome) { "The Solr home is unknown" }.toString()
    private val logsDir = requireNotNull(context.logsDir) { "The logs directory is unknown" }.toString()
    private val port = context.port

    private val env = linkedMapOf<String, String>()
    private val files = linkedMapOf<String, String>()

    /** @param extraJvmOpts options of the command line, which override everything else */
    fun build(extraJvmOpts: List<String> = emptyList()): SolrLaunchPlan {
        val sslEnabled = settings[SettingKeys.SSL_ENABLED]
        val bindHost = settings.getOrNull(SettingKeys.BIND_HOST)

        val javaArgs = buildList {
            add("-server")
            addAll(memory())
            addAll(settings.getOrNull(SettingKeys.GC_OPTIONS) ?: DEFAULT_GC_OPTIONS)
            addAll(gcLog())
            addAll(accessLists())
            settings.getOrNull(SettingKeys.MODULES).orEmpty().flatMap { it.split(',') }.map { it.trim() }.filter { it.isNotEmpty() }
                .takeIf { it.isNotEmpty() }?.let { add("-Dsolr.modules=${it.joinToString(",")}") }
            addAll(jmx(bindHost))
            addAll(cloud())
            add("-Dsolr.logs.dir=$logsDir")
            add("-Dsolr.port.listen=$port")
            add("-DSTOP.PORT=${settings.getOrNull(SettingKeys.STOP_PORT) ?: (port - 1000)}")
            add("-DSTOP.KEY=${settings[SettingKeys.STOP_KEY]}")
            add("-Djava.io.tmpdir=${java.tmpDir}")
            advertisedHost(bindHost)?.let { add("-Dsolr.host.advertise=$it") }
            add("-Duser.timezone=${settings[SettingKeys.TIMEZONE]}")
            add("-XX:-OmitStackTraceInFastThrow")
            add("-XX:+CrashOnOutOfMemoryError")
            add("-XX:ErrorFile=$logsDir/jvm_crash_%p.log")
            add("-Djetty.home=$serverDir")
            add("-Dsolr.solr.home=$solrHome")
            add("-Dsolr.install.dir=$installDir")
            add("-Dsolr.install.symDir=${settings.getOrNull(SettingKeys.INSTALL_SYM_DIR) ?: installDir}")
            settings.getOrNull(SettingKeys.LOG4J_PROPS)?.let { add("-Dlog4j.configurationFile=$it") }
            addAll(scriptOptions(sslEnabled, bindHost))
            addAll(securityManager())
            // the CLI's zk upload and the node's configset API refuse the same types
            add("-D${SettingKeys.CONFIGSET_FORBIDDEN_MIMETYPES.key}=${settings[SettingKeys.CONFIGSET_FORBIDDEN_MIMETYPES]}")
            settings.nodeProperties().forEach { (key, value) -> add("-D$key=$value") }
            addAll(settings.getOrNull(SettingKeys.OPTS).orEmpty())
            addAll(extraJvmOpts)
        }
        return SolrLaunchPlan(javaArgs, jettyModules(sslEnabled), env, files)
    }

    private fun memory(): List<String> {
        val heap = settings.getOrNull(SettingKeys.HEAP)
        val javaMemory = settings.getOrNull(SettingKeys.JAVA_MEMORY)
        if (heap == null && javaMemory != null) return javaMemory.split(Regex("""\s+""")).filter { it.isNotEmpty() }
        val size = heap ?: DEFAULT_HEAP
        return listOf("-Xms$size", "-Xmx$size")
    }

    private fun gcLog(): List<String> {
        val options = settings.getOrNull(SettingKeys.GC_LOG_OPTIONS)?.takeIf { it.isNotEmpty() } ?: listOf("-Xlog:gc*")
        if (java.openJ9) {
            return options + listOf(
                "-Xverbosegclog:$logsDir/solr_gc.log",
                "-XX:+UseGCLogFileRotation",
                "-XX:NumberOfGCLogFiles=9",
                "-XX:GCLogFileSize=20M",
            )
        }
        return options.map {
            if (PLAIN_GC_LOG.matches(it)) "$it:file=$logsDir/solr_gc.log:time,uptime:filecount=9,filesize=20M" else it
        }
    }

    private fun accessLists(): List<String> {
        fun entries(key: org.apache.solr.cli.settings.SettingKey<List<String>>) =
            settings.getOrNull(key).orEmpty().flatMap { it.split(',') }.filter { it.isNotEmpty() }.joinToString(",")
        return listOf(
            "-Dsolr.jetty.inetaccess.includes=${entries(SettingKeys.ACLS_ALLOW)}",
            "-Dsolr.jetty.inetaccess.excludes=${entries(SettingKeys.ACLS_DENY)}",
        )
    }

    private fun jmx(bindHost: String?): List<String> {
        if (!settings[SettingKeys.JMX_ENABLED]) return emptyList()
        val rmiPort = settings.getOrNull(SettingKeys.JMX_RMI_PORT) ?: (port + 10_000)
        require(rmiPort in 1..MAX_PORT) { "The JMX RMI port is $rmiPort, which is invalid" }
        return buildList {
            add("-Dcom.sun.management.jmxremote")
            add("-Dcom.sun.management.jmxremote.local.only=false")
            add("-Dcom.sun.management.jmxremote.ssl=false")
            add("-Dcom.sun.management.jmxremote.authenticate=false")
            add("-Dcom.sun.management.jmxremote.port=$rmiPort")
            add("-Dcom.sun.management.jmxremote.rmi.port=$rmiPort")
            settings.getOrNull(SettingKeys.ADVERTISE_HOST)?.let { add("-Djava.rmi.server.hostname=$it") }
        }
    }

    private fun cloud(): List<String> {
        if (!mode.isCloud) return emptyList()
        return buildList {
            add("-Dsolr.zookeeper.client.timeout=${settings[SettingKeys.ZK_CLIENT_TIMEOUT_MS]}")
            val zkHost = settings.getOrNull(SettingKeys.ZK_HOST)
            if (zkHost != null) {
                add("-DzkHost=$zkHost")
            } else {
                require(settings[SettingKeys.ZK_EMBEDDED_ENABLED]) {
                    "No ZooKeeper host is set and the embedded ZooKeeper is disabled"
                }
                require(port <= MAX_EMBEDDED_ZK_SOLR_PORT) {
                    "No ZooKeeper host is set and the Solr port is $port, " +
                        "which would result in an invalid embedded ZooKeeper port"
                }
                add("-Dsolr.zookeeper.server.enabled=true")
            }
            addAll(zkCredsAndAcls())
            if (settings[SettingKeys.ZK_CREATE_CHROOT_ENABLED]) add("-DcreateZkChroot=true")
            if (settings[SettingKeys.SOLR_XML_REQUIRED_ENABLED]) add("-Dsolr.solrxml.required=true")
        }
    }

    /**
     * The ZooKeeper options, with the digest accounts moved into a credentials file: a password on
     * the command line can be read by every user of the machine.
     */
    private fun zkCredsAndAcls(): List<String> {
        val (accounts, options) = settings.getOrNull(SettingKeys.ZK_CREDS_AND_ACLS).orEmpty()
            .partition { option -> DIGEST_ACCOUNT_PROPERTIES.any { option.startsWith("-D$it=") } }
        if (accounts.isEmpty()) return options
        require(options.none { it.startsWith("-D$DIGEST_CREDENTIALS_FILE=") }) {
            "Give the ZooKeeper digest accounts either in -D$DIGEST_CREDENTIALS_FILE or as options, not both"
        }
        val file = Path(solrHome, DIGEST_CREDENTIALS_FILE_NAME).toString()
        files[file] = accounts.joinToString("") { option ->
            val (key, value) = option.removePrefix("-D").split('=', limit = 2)
            "$key=${escapeProperty(value)}\n"
        }
        return options + "-D$DIGEST_CREDENTIALS_FILE=$file"
    }

    private fun escapeProperty(value: String) = buildString {
        value.forEachIndexed { i, c ->
            when (c) {
                '\\' -> append("\\\\")
                '\n' -> append("\\n")
                '\r' -> append("\\r")
                ' ' -> append(if (i == 0) "\\ " else " ")
                else -> append(c)
            }
        }
    }

    /** A node that only listens on localhost must not tell others to reach it elsewhere. */
    private fun advertisedHost(bindHost: String?): String? =
        settings.getOrNull(SettingKeys.ADVERTISE_HOST)
            ?: "localhost".takeIf { (bindHost ?: LOCALHOST_IP) == LOCALHOST_IP }

    private fun scriptOptions(sslEnabled: Boolean, bindHost: String?): List<String> = buildList {
        if (settings[SettingKeys.PLACEMENT_PLUGIN_ENABLED]) {
            add("-Dsolr.placementplugin.default=${settings[SettingKeys.PLACEMENT_PLUGIN_MODE].lowercase()}")
        }
        settings.getOrNull(SettingKeys.ADVERTISE_PORT)?.let { add("-Dsolr.port.advertise=$it") }
        bindHost?.let { add("-Dsolr.host.bind=$it") }
        add("-Xss${settings[SettingKeys.JAVA_STACK_SIZE]}")
        context.dataHome?.let { add("-Dsolr.data.home=$it") }
        settings[SettingKeys.LOG_LEVEL].takeIf { it != "INFO" }?.let { add("-Dsolr.log.level=$it") }
        if (!settings[SettingKeys.ADMIN_ENABLED]) add("-DdisableAdminUI=true")
        if (settings[SettingKeys.REMOTE_STREAMING_ENABLED]) add("-Dsolr.enableRemoteStreaming=true")
        if (settings[SettingKeys.STREAM_BODY_ENABLED]) add("-Dsolr.enableStreamBody=true")
        if (settings[SettingKeys.CORES_DELETE_UNKNOWN_ENABLED]) {
            add("-Dsolr.cloud.startup.delete.unknown.cores.enabled=true")
        }
        if (sslEnabled) addAll(ssl())
        addAll(authentication())
        addAll(settings.getOrNull(SettingKeys.INTERNAL_OPTS).orEmpty())
        addAll(heapDump())
        add("--add-modules")
        add("jdk.incubator.vector")
        add("--enable-native-access=ALL-UNNAMED")
    }

    private fun heapDump(): List<String> {
        if (!settings[SettingKeys.HEAP_DUMP_ENABLED]) return emptyList()
        val dir = settings.getOrNull(SettingKeys.HEAP_DUMP_DIR) ?: "$logsDir/dumps"
        return listOf("-XX:+HeapDumpOnOutOfMemoryError", "-XX:HeapDumpPath=$dir")
    }

    private fun securityManager(): List<String> {
        val enabled = settings.getOrNull(SettingKeys.SECURITY_MANAGER_ENABLED) ?: true
        if (!enabled || java.majorVersion >= NO_SECURITY_MANAGER_FROM_JAVA) return emptyList()
        return listOf(
            "-Djava.security.manager",
            "-Djava.security.policy=$serverDir/etc/security.policy",
            "-Djava.security.properties=$serverDir/etc/security.properties",
            "-Dsolr.internal.network.permission=*",
        )
    }

    private fun authentication(): List<String> {
        val type = settings.getOrNull(SettingKeys.AUTH_TYPE)
        val builder = when {
            type == null -> settings.getOrNull(SettingKeys.AUTH_CLIENT_BUILDER)
            type.equals("basic", ignoreCase = true) -> BASIC_AUTH_CUSTOMIZER
            else -> throw IllegalArgumentException(
                "Value '$type' of ${SettingKeys.AUTH_TYPE.key} is invalid, the supported type is basic",
            )
        }
        val userAsPassword = "-Dsolr.security.auth.basicauth.allowuseraspassword=true"
            .takeIf { settings[SettingKeys.AUTH_BASIC_USER_AS_PASSWORD_ENABLED] }
        val clientConfig = settings.getOrNull(SettingKeys.AUTH_CLIENT_CONFIG)?.let { "-Dsolr.httpclient.config=$it" }
        return listOfNotNull(builder?.let { "-Dsolr.solrj.http.jetty.customizer=$it" }, userAsPassword, clientConfig) +
            settings.getOrNull(SettingKeys.AUTH_OPTIONS)?.let(::listItems).orEmpty()
    }

    private fun ssl(): List<String> = buildList {
        val reload = settings[SettingKeys.SSL_RELOAD_ENABLED]
        val securityManager = (settings.getOrNull(SettingKeys.SECURITY_MANAGER_ENABLED) ?: true) &&
            java.majorVersion < NO_SECURITY_MANAGER_FROM_JAVA
        val needsParentPath = reload && securityManager

        if (reload) add("-Dsolr.keystore.reload.enabled=true")
        val keyStore = settings.getOrNull(SettingKeys.SSL_KEY_STORE)
        if (keyStore != null) {
            add("-Dsolr.jetty.keystore=$keyStore")
            if (needsParentPath) add("-Dsolr.jetty.keystoreParentPath=${parentOf(keyStore)}")
        }
        secret(SettingKeys.SSL_KEY_STORE_PASSWORD)
        add("-Dsolr.jetty.keystore.type=${settings[SettingKeys.SSL_KEY_STORE_TYPE]}")

        val trustStore = settings.getOrNull(SettingKeys.SSL_TRUST_STORE)
        if (trustStore != null) add("-Dsolr.jetty.truststore=$trustStore")
        secret(SettingKeys.SSL_TRUST_STORE_PASSWORD)
        add("-Dsolr.jetty.truststore.type=${settings[SettingKeys.SSL_TRUST_STORE_TYPE]}")

        if (settings[SettingKeys.SSL_CLIENT_HOSTNAME_VERIFICATION_ENABLED]) add("-Dsolr.jetty.ssl.verifyClientHostName=HTTPS")
        settings.getOrNull(SettingKeys.SSL_CLIENT_NEED_AUTH_ENABLED)?.let {
            add("-Dsolr.jetty.ssl.need.client.auth.enabled=$it")
        }
        settings.getOrNull(SettingKeys.SSL_CLIENT_WANT_AUTH_ENABLED)?.let {
            add("-Dsolr.jetty.ssl.want.client.auth.enabled=$it")
        }

        val clientKeyStore = settings.getOrNull(SettingKeys.SSL_CLIENT_KEY_STORE)
        if (clientKeyStore != null) {
            add("-Djavax.net.ssl.keyStore=$clientKeyStore")
            secret(SettingKeys.SSL_CLIENT_KEY_STORE_PASSWORD)
            settings.getOrNull(SettingKeys.SSL_CLIENT_KEY_STORE_TYPE)?.let { add("-Djavax.net.ssl.keyStoreType=$it") }
            if (needsParentPath) add("-Djavax.net.ssl.keyStoreParentPath=${parentOf(clientKeyStore)}")
        } else {
            keyStore?.let { add("-Djavax.net.ssl.keyStore=$it") }
            add("-Djavax.net.ssl.keyStoreType=${settings[SettingKeys.SSL_KEY_STORE_TYPE]}")
        }

        settings.getOrNull(SettingKeys.SSL_CHECK_PEER_NAME_ENABLED)?.let {
            add("-Dsolr.ssl.check.peer.name.enabled=$it")
            add("-Dsolr.jetty.ssl.sni.host.check.enabled=$it")
        }

        val clientTrustStore = settings.getOrNull(SettingKeys.SSL_CLIENT_TRUST_STORE)
        if (clientTrustStore != null) {
            add("-Djavax.net.ssl.trustStore=$clientTrustStore")
            secret(SettingKeys.SSL_CLIENT_TRUST_STORE_PASSWORD)
            settings.getOrNull(SettingKeys.SSL_CLIENT_TRUST_STORE_TYPE)?.let { add("-Djavax.net.ssl.trustStoreType=$it") }
        } else {
            trustStore?.let { add("-Djavax.net.ssl.trustStore=$it") }
            add("-Djavax.net.ssl.trustStoreType=${settings[SettingKeys.SSL_TRUST_STORE_TYPE]}")
        }

        add("-Dsolr.jetty.https.port=$port")
    }

    /** Hands a password to the child process through its environment, where Solr reads it from. */
    private fun secret(key: org.apache.solr.cli.settings.SettingKey<String>) {
        settings.getOrNull(key)?.takeIf { it.isNotEmpty() }?.let { env[key.envName] = it }
    }

    private fun parentOf(path: String): String {
        val index = path.lastIndexOfAny(charArrayOf('/', '\\'))
        return if (index <= 0) path.substring(0, maxOf(index, 0)).ifEmpty { "/" } else path.substring(0, index)
    }

    private fun jettyModules(sslEnabled: Boolean): List<String> = buildList {
        if (sslEnabled) {
            add("--module=https")
            add("--lib=$serverDir/solr-webapp/webapp/WEB-INF/lib/*")
            if (settings[SettingKeys.SSL_RELOAD_ENABLED]) add("--module=ssl-reload")
        } else {
            add("--module=http")
        }
        if (settings[SettingKeys.JETTY_GRACEFUL_ENABLED]) add("--module=graceful")
        if (settings[SettingKeys.REQUESTLOG_ENABLED]) add("--module=requestlog")
        if (settings[SettingKeys.GZIP_ENABLED]) add("--module=gzip")
        if (settings[SettingKeys.NEW_UI_ENABLED]) add("--module=new-ui")
    }

    private companion object {
        const val DEFAULT_HEAP = "512m"
        const val MAX_PORT = 65_535
        const val MAX_EMBEDDED_ZK_SOLR_PORT = 64_535
        const val DIGEST_CREDENTIALS_FILE = "zkDigestCredentialsFile"
        const val DIGEST_CREDENTIALS_FILE_NAME = "zk-digest-credentials.properties"
        val DIGEST_ACCOUNT_PROPERTIES = listOf(
            "zkDigestUsername",
            "zkDigestPassword",
            "zkDigestReadonlyUsername",
            "zkDigestReadonlyPassword",
        )
        const val NO_SECURITY_MANAGER_FROM_JAVA = 24
        const val LOCALHOST_IP = "127.0.0.1"
        const val BASIC_AUTH_CUSTOMIZER = "org.apache.solr.client.solrj.jetty.PreemptiveBasicAuthClientCustomizer"
        val PLAIN_GC_LOG = Regex("""^-Xlog:gc[^:]*$""")
        val DEFAULT_GC_OPTIONS = listOf(
            "-XX:+UseG1GC",
            "-XX:+PerfDisableSharedMem",
            "-XX:+ParallelRefProcEnabled",
            "-XX:MaxGCPauseMillis=250",
            "-XX:+UseLargePages",
            "-XX:+AlwaysPreTouch",
            "-XX:+ExplicitGCInvokesConcurrent",
        )
    }
}

/** The passwords a node reads from its environment, as [JvmArgsBuilder] hands them over. */
internal fun nodeSecretEnvironment(settings: Settings): Map<String, String> = listOf(
    SettingKeys.SSL_KEY_STORE_PASSWORD,
    SettingKeys.SSL_TRUST_STORE_PASSWORD,
    SettingKeys.SSL_CLIENT_KEY_STORE_PASSWORD,
    SettingKeys.SSL_CLIENT_TRUST_STORE_PASSWORD,
).mapNotNull { key -> settings.getOrNull(key)?.takeIf { it.isNotEmpty() }?.let { key.envName to it } }.toMap()
