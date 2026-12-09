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

import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertTrue
import kotlinx.io.files.Path
import org.apache.solr.cli.domain.SolrMode
import org.apache.solr.cli.domain.UrlScheme
import org.apache.solr.cli.instance.InstanceContext
import org.apache.solr.cli.settings.EnvSource
import org.apache.solr.cli.settings.MapSource
import org.apache.solr.cli.settings.Settings
import org.apache.solr.cli.settings.YamlSource

class JvmArgsBuilderTest {

    private fun context(home: String = "/opt/solr/server/solr", port: Int = 8983) = InstanceContext(
        installDir = Path("/opt/solr"),
        serverDir = Path("/opt/solr/server"),
        solrHome = Path(home),
        dataHome = null,
        logsDir = Path("/opt/solr/server/logs"),
        pidDir = Path("/opt/solr/bin"),
        port = port,
        scheme = UrlScheme.http,
        solrUrl = "http://127.0.0.1:$port/solr",
    )

    private fun plan(
        vararg env: Pair<String, String>,
        mode: SolrMode = SolrMode.UserManaged,
        context: InstanceContext = context(),
        javaMajor: Int = 21,
    ) = JvmArgsBuilder(
        settings = Settings(listOf(EnvSource(env.toMap()))),
        context = context,
        mode = mode,
        java = JavaEnvironment(majorVersion = javaMajor, tmpDir = "/tmp"),
    ).build().unixPaths()

    /** Windows renders the paths of the fixtures with backslashes. */
    private fun SolrLaunchPlan.unixPaths() = SolrLaunchPlan(
        javaArgs.map { it.replace('\\', '/') },
        jettyArgs.map { it.replace('\\', '/') },
        env,
        files.mapKeys { it.key.replace('\\', '/') },
    )

    private fun settingsPlan(vararg values: Pair<String, String>, mode: SolrMode = SolrMode.UserManaged) =
        JvmArgsBuilder(
            Settings(listOf(MapSource(values.toMap()))),
            context(),
            mode,
            JavaEnvironment(majorVersion = 21, tmpDir = "/tmp"),
        ).build().unixPaths()

    @Test
    fun unknownSolrKeysOfTheConfigFileComeBeforeSolrOpts() {
        val args = JvmArgsBuilder(
            Settings(listOf(EnvSource(mapOf("SOLR_OPTS" to "-Dsolr.autoSoftCommit.maxTime=1")), YamlSource("solr.autoSoftCommit.maxTime: 3000\n"))),
            context(),
            SolrMode.UserManaged,
            JavaEnvironment(majorVersion = 21, tmpDir = "/tmp"),
        ).build().javaArgs
        val fromFile = args.indexOf("-Dsolr.autoSoftCommit.maxTime=3000")
        assertTrue(fromFile >= 0, args.toString())
        // the later one wins in Java, so solr.opts overrides the file
        assertTrue(fromFile < args.indexOf("-Dsolr.autoSoftCommit.maxTime=1"), args.toString())
    }

    @Test
    fun theModulesSettingReachesTheNode() {
        val fromFile = JvmArgsBuilder(
            Settings(listOf(YamlSource("solr.modules:\n  - extraction\n  - ltr\n"))),
            context(),
            SolrMode.UserManaged,
            JavaEnvironment(majorVersion = 21, tmpDir = "/tmp"),
        ).build().javaArgs
        assertContains(fromFile, "-Dsolr.modules=extraction,ltr")
        assertContains(settingsPlan("solr.modules" to "sql, ltr").javaArgs, "-Dsolr.modules=sql,ltr")
        assertTrue(settingsPlan().javaArgs.none { it.startsWith("-Dsolr.modules") })
    }

    @Test
    fun theForbiddenConfigsetTypesReachTheNode() {
        assertContains(
            settingsPlan("solr.configset.upload.mimetypes.forbidden" to "application/zip").javaArgs,
            "-Dsolr.configset.upload.mimetypes.forbidden=application/zip",
        )
    }

    @Test
    fun defaultHeapIs512m() {
        val args = plan().javaArgs
        assertContains(args, "-Xms512m")
        assertContains(args, "-Xmx512m")
    }

    @Test
    fun heapSettingSetsBothBounds() {
        val args = plan("SOLR_HEAP" to "2g").javaArgs
        assertContains(args, "-Xms2g")
        assertContains(args, "-Xmx2g")
        assertFalse(args.contains("-Xms512m"))
    }

    @Test
    fun javaMemoryIsUsedAsIsWithoutHeap() {
        val args = plan("SOLR_JAVA_MEMORY" to "-Xms1g -Xmx3g").javaArgs
        assertContains(args, "-Xmx3g")
        assertFalse(args.contains("-Xms512m"))
    }

    @Test
    fun heapWinsOverJavaMemory() {
        val args = plan("SOLR_HEAP" to "2g", "SOLR_JAVA_MEMORY" to "-Xmx3g").javaArgs
        assertContains(args, "-Xmx2g")
        assertFalse(args.contains("-Xmx3g"))
    }

    @Test
    fun stackSizeIsPassedAsXss() {
        assertContains(plan("SOLR_JAVA_STACK_SIZE" to "512k").javaArgs, "-Xss512k")
        assertContains(plan().javaArgs, "-Xss256k")
    }

    @Test
    fun gcTuningDefaultsToG1() {
        val args = plan().javaArgs
        assertContains(args, "-XX:+UseG1GC")
        assertContains(args, "-XX:MaxGCPauseMillis=250")
    }

    @Test
    fun gcTuningCanBeReplaced() {
        val args = plan("SOLR_JAVA_GC_OPTIONS" to "-XX:+UseZGC").javaArgs
        assertContains(args, "-XX:+UseZGC")
        assertFalse(args.contains("-XX:+UseG1GC"))
    }

    @Test
    fun gcLogGoesToTheLogsDirectory() {
        assertContains(
            plan().javaArgs,
            "-Xlog:gc*:file=/opt/solr/server/logs/solr_gc.log:time,uptime:filecount=9,filesize=20M",
        )
    }

    @Test
    fun fixedJvmFlags() {
        val args = plan().javaArgs
        assertEquals("-server", args.first())
        assertContains(args, "-XX:-OmitStackTraceInFastThrow")
        assertContains(args, "-XX:+CrashOnOutOfMemoryError")
        assertContains(args, "-XX:ErrorFile=/opt/solr/server/logs/jvm_crash_%p.log")
        assertContains(args, "--add-modules")
        assertContains(args, "jdk.incubator.vector")
        assertContains(args, "--enable-native-access=ALL-UNNAMED")
        assertContains(args, "-Duser.timezone=UTC")
        assertContains(args, "-Djava.io.tmpdir=/tmp")
    }

    @Test
    fun directoriesAndPortsArePassedAsSystemProperties() {
        val args = plan().javaArgs
        assertContains(args, "-Djetty.home=/opt/solr/server")
        assertContains(args, "-Dsolr.solr.home=/opt/solr/server/solr")
        assertContains(args, "-Dsolr.install.dir=/opt/solr")
        assertContains(args, "-Dsolr.logs.dir=/opt/solr/server/logs")
        assertContains(args, "-Dsolr.port.listen=8983")
        assertContains(args, "-DSTOP.PORT=7983")
        assertContains(args, "-DSTOP.KEY=SolrRocks")
    }

    @Test
    fun solrHomeWithSpacesAndUnicodeStaysOneArgument() {
        val home = "/data/my solr/héllo wörld"
        val args = plan(context = context(home = home)).javaArgs
        assertContains(args, "-Dsolr.solr.home=$home")
    }

    @Test
    fun localhostBindingAdvertisesLocalhost() {
        assertContains(plan().javaArgs, "-Dsolr.host.advertise=localhost")
    }

    @Test
    fun explicitBindHostIsPassedAndNotAdvertisedAsLocalhost() {
        val args = plan("SOLR_BIND_HOST" to "0.0.0.0").javaArgs
        assertContains(args, "-Dsolr.host.bind=0.0.0.0")
        assertFalse(args.contains("-Dsolr.host.advertise=localhost"))
    }

    @Test
    fun advertiseHostAndPortWin() {
        val args = plan("SOLR_ADVERTISE_HOST" to "node1.example.org", "SOLR_ADVERTISE_PORT" to "9000").javaArgs
        assertContains(args, "-Dsolr.host.advertise=node1.example.org")
        assertContains(args, "-Dsolr.port.advertise=9000")
    }

    @Test
    fun solrCloudWithoutZkHostStartsEmbeddedZookeeper() {
        val args = plan(mode = SolrMode.Cloud).javaArgs
        assertContains(args, "-Dsolr.zookeeper.server.enabled=true")
        assertContains(args, "-Dsolr.zookeeper.client.timeout=30000")
        assertFalse(args.any { it.startsWith("-DzkHost=") })
    }

    @Test
    fun solrCloudWithZkHostConnectsToIt() {
        val args = plan("SOLR_ZK_HOST" to "zk1:2181,zk2:2181/solr", mode = SolrMode.Cloud).javaArgs
        assertContains(args, "-DzkHost=zk1:2181,zk2:2181/solr")
        assertFalse(args.contains("-Dsolr.zookeeper.server.enabled=true"))
    }

    @Test
    fun theZooKeeperCredentialsAndAclsGoToACloudNode() {
        val options = "-DzkACLProvider=org.apache.solr.common.cloud.DigestZkACLProvider -DzkDigestCredentialsFile=/etc/zk.properties"
        val args = plan("SOLR_ZK_CREDS_AND_ACLS" to options, mode = SolrMode.Cloud).javaArgs
        assertContains(args, "-DzkACLProvider=org.apache.solr.common.cloud.DigestZkACLProvider")
        assertContains(args, "-DzkDigestCredentialsFile=/etc/zk.properties")
        assertFalse(plan("SOLR_ZK_CREDS_AND_ACLS" to options).javaArgs.any { it.startsWith("-DzkACLProvider") })
    }

    @Test
    fun theDigestAccountsOfTheOptionsStayOffTheNodeCommandLine() {
        val options = "-DzkACLProvider=org.apache.solr.common.cloud.DigestZkACLProvider " +
            "-DzkDigestUsername=zk-admin -DzkDigestPassword=S3cret " +
            "-DzkDigestReadonlyUsername=zk-reader -DzkDigestReadonlyPassword=R3ad"
        val plan = plan("SOLR_ZK_CREDS_AND_ACLS" to options, mode = SolrMode.Cloud)
        val file = "/opt/solr/server/solr/zk-digest-credentials.properties"

        assertFalse(plan.javaArgs.any { "S3cret" in it || "R3ad" in it || it.startsWith("-DzkDigestUsername") }, plan.javaArgs.toString())
        assertContains(plan.javaArgs, "-DzkACLProvider=org.apache.solr.common.cloud.DigestZkACLProvider")
        assertContains(plan.javaArgs, "-DzkDigestCredentialsFile=$file")
        val properties = plan.files.getValue(file).lines()
        assertContains(properties, "zkDigestUsername=zk-admin")
        assertContains(properties, "zkDigestPassword=S3cret")
        assertContains(properties, "zkDigestReadonlyUsername=zk-reader")
        assertContains(properties, "zkDigestReadonlyPassword=R3ad")
    }

    @Test
    fun digestAccountsAndACredentialsFileDoNotMix() {
        val options = "-DzkDigestCredentialsFile=/etc/zk.properties -DzkDigestPassword=S3cret"
        val e = assertFailsWith<IllegalArgumentException> { plan("SOLR_ZK_CREDS_AND_ACLS" to options, mode = SolrMode.Cloud) }
        assertContains(e.message.orEmpty(), "zkDigestCredentialsFile")
        assertFalse("S3cret" in e.message.orEmpty())
    }

    @Test
    fun embeddedZookeeperNeedsAPortBelow64536() {
        val e = assertFailsWith<IllegalArgumentException> {
            plan(mode = SolrMode.Cloud, context = context(port = 64536))
        }
        assertContains(e.message.orEmpty(), "64536")
    }

    @Test
    fun userManagedModeHasNoCloudProperties() {
        val args = plan().javaArgs
        assertFalse(args.any { it.startsWith("-DzkHost=") || it.contains("zookeeper") })
    }

    @Test
    fun jmxIsOffByDefaultAndOnRequest() {
        assertFalse(plan().javaArgs.any { it.contains("jmxremote") })
        val args = plan("SOLR_JMX_ENABLED" to "true").javaArgs
        assertContains(args, "-Dcom.sun.management.jmxremote.port=18983")
        assertContains(args, "-Dcom.sun.management.jmxremote.rmi.port=18983")
        assertFalse(args.any { it.startsWith("-Djava.rmi.server.hostname") })
        assertContains(
            plan("SOLR_JMX_ENABLED" to "true", "SOLR_ADVERTISE_HOST" to "node1").javaArgs,
            "-Djava.rmi.server.hostname=node1",
        )
    }

    @Test
    fun jmxPortMustBeValid() {
        assertFailsWith<IllegalArgumentException> {
            plan("SOLR_JMX_ENABLED" to "true", context = context(port = 60000))
        }
    }

    @Test
    fun securityManagerIsOnForOlderJavasUnlessSwitchedOff() {
        assertContains(plan(javaMajor = 21).javaArgs, "-Djava.security.manager")
        assertFalse(plan("SOLR_SECURITY_MANAGER_ENABLED" to "false").javaArgs.contains("-Djava.security.manager"))
        assertFalse(plan(javaMajor = 24).javaArgs.contains("-Djava.security.manager"))
    }

    @Test
    fun securityManagerUsesServerPolicyFiles() {
        val args = plan().javaArgs
        assertContains(args, "-Djava.security.policy=/opt/solr/server/etc/security.policy")
        assertContains(args, "-Djava.security.properties=/opt/solr/server/etc/security.properties")
    }

    @Test
    fun heapDumpIsOffByDefault() {
        assertFalse(plan().javaArgs.any { it.contains("HeapDump") })
    }

    @Test
    fun heapDumpWritesToTheLogsDumpDirectory() {
        val args = plan("SOLR_HEAP_DUMP_ENABLED" to "true").javaArgs
        assertContains(args, "-XX:+HeapDumpOnOutOfMemoryError")
        assertContains(args, "-XX:HeapDumpPath=/opt/solr/server/logs/dumps")
    }

    @Test
    fun heapDumpDirectoryCanBeChosen() {
        val args = plan("SOLR_HEAP_DUMP_ENABLED" to "true", "SOLR_HEAP_DUMP_DIR" to "/var/dumps").javaArgs
        assertContains(args, "-XX:HeapDumpPath=/var/dumps")
    }

    @Test
    fun heapDumpDirWithoutEnableDoesNothing() {
        assertFalse(plan("SOLR_HEAP_DUMP_DIR" to "/var/dumps").javaArgs.any { it.contains("HeapDump") })
    }

    @Test
    fun ipAccessListsAreAlwaysPassed() {
        val args = plan("SOLR_SECURITY_ACLS_ALLOW" to "10.0.0.0/8", "SOLR_SECURITY_ACLS_DENY" to "10.1.0.0/16").javaArgs
        assertContains(args, "-Dsolr.jetty.inetaccess.includes=10.0.0.0/8")
        assertContains(args, "-Dsolr.jetty.inetaccess.excludes=10.1.0.0/16")
        assertContains(plan().javaArgs, "-Dsolr.jetty.inetaccess.includes=")
    }

    @Test
    fun userOptionsComeLastSoTheyOverride() {
        val plan = JvmArgsBuilder(
            Settings(listOf(EnvSource(mapOf("SOLR_OPTS" to "-Dfoo=1")))),
            context(),
            SolrMode.UserManaged,
            JavaEnvironment(majorVersion = 21, tmpDir = "/tmp"),
        ).build(extraJvmOpts = listOf("-Dbar=2")).unixPaths()
        assertEquals(listOf("-Dfoo=1", "-Dbar=2"), plan.javaArgs.takeLast(2))
    }

    @Test
    fun dataHomeIsPassedWhenSet() {
        val ctx = context().copy(dataHome = Path("/data/solr"))
        assertContains(plan(context = ctx).javaArgs, "-Dsolr.data.home=/data/solr")
    }

    @Test
    fun placementPluginIsOptIn() {
        assertFalse(plan().javaArgs.any { it.contains("placementplugin") })
        val args = plan("SOLR_PLUGINS_PLACEMENT_ENABLED" to "true", "SOLR_PLUGINS_PLACEMENT_MODE" to "affinity").javaArgs
        assertContains(args, "-Dsolr.placementplugin.default=affinity")
    }

    @Test
    fun cloudStartupOptions() {
        val args = plan(
            "SOLR_ZK_HOST" to "zk:2181/x",
            "SOLR_ZK_CREATE_CHROOT_ENABLED" to "true",
            "SOLR_SOLR_XML_REQUIRED_ENABLED" to "true",
            mode = SolrMode.Cloud,
        ).javaArgs
        assertContains(args, "-DcreateZkChroot=true")
        assertContains(args, "-Dsolr.solrxml.required=true")
    }

    @Test
    fun log4jConfigurationIsPassedWhenSet() {
        assertContains(plan("SOLR_LOG4J_PROPS" to "/etc/solr/log4j2.xml").javaArgs, "-Dlog4j.configurationFile=/etc/solr/log4j2.xml")
    }

    @Test
    fun logLevelIsOnlyPassedWhenItDiffersFromTheDefault() {
        assertFalse(plan().javaArgs.any { it.startsWith("-Dsolr.log.level") })
        assertContains(plan("SOLR_LOG_LEVEL" to "WARN").javaArgs, "-Dsolr.log.level=WARN")
    }

    // region jetty modules

    @Test
    fun defaultJettyModules() {
        assertEquals(
            listOf("--module=http", "--module=requestlog", "--module=gzip", "--module=new-ui"),
            plan().jettyArgs,
        )
    }

    @Test
    fun jettyModulesCanBeSwitchedOff() {
        val jetty = plan(
            "SOLR_REQUESTLOG_ENABLED" to "false",
            "SOLR_GZIP_ENABLED" to "false",
            "SOLR_FEATURES_EXPERIMENTAL_NEW_UI_ENABLED" to "false",
        ).jettyArgs
        assertEquals(listOf("--module=http"), jetty)
    }

    @Test
    fun gracefulShutdownModuleIsOptIn() {
        assertContains(plan("SOLR_JETTY_GRACEFUL_ENABLED" to "true").jettyArgs, "--module=graceful")
    }

    // endregion

    // region ssl

    private val ssl = arrayOf(
        "SOLR_SSL_ENABLED" to "true",
        "SOLR_SSL_KEY_STORE" to "/etc/solr/ks.p12",
        "SOLR_SSL_KEY_STORE_PASSWORD" to "ks-secret",
        "SOLR_SSL_TRUST_STORE" to "/etc/solr/ts.p12",
        "SOLR_SSL_TRUST_STORE_PASSWORD" to "ts-secret",
        "SOLR_SECURITY_MANAGER_ENABLED" to "false",
    )

    @Test
    fun sslSwitchesJettyToHttpsWithReload() {
        val jetty = plan(*ssl).jettyArgs
        assertEquals("--module=https", jetty.first())
        assertContains(jetty, "--lib=/opt/solr/server/solr-webapp/webapp/WEB-INF/lib/*")
        assertContains(jetty, "--module=ssl-reload")
        assertFalse(jetty.contains("--module=http"))
    }

    @Test
    fun sslReloadCanBeDisabled() {
        val jetty = plan(*ssl, "SOLR_SSL_RELOAD_ENABLED" to "false").jettyArgs
        assertFalse(jetty.contains("--module=ssl-reload"))
    }

    @Test
    fun sslAddsKeystoreProperties() {
        val args = plan(*ssl).javaArgs
        assertContains(args, "-Dsolr.keystore.reload.enabled=true")
        assertContains(args, "-Dsolr.jetty.keystore=/etc/solr/ks.p12")
        assertContains(args, "-Dsolr.jetty.keystore.type=PKCS12")
        assertContains(args, "-Dsolr.jetty.truststore=/etc/solr/ts.p12")
        assertContains(args, "-Djavax.net.ssl.keyStore=/etc/solr/ks.p12")
        assertContains(args, "-Djavax.net.ssl.trustStore=/etc/solr/ts.p12")
        assertContains(args, "-Dsolr.jetty.ssl.verifyClientHostName=HTTPS")
        assertContains(args, "-Dsolr.jetty.https.port=8983")
    }

    @Test
    fun clientStoresTakePrecedenceForJavaxProperties() {
        val args = plan(*ssl, "SOLR_SSL_CLIENT_KEY_STORE" to "/c/ks", "SOLR_SSL_CLIENT_TRUST_STORE" to "/c/ts").javaArgs
        assertContains(args, "-Djavax.net.ssl.keyStore=/c/ks")
        assertContains(args, "-Djavax.net.ssl.trustStore=/c/ts")
        assertFalse(args.contains("-Djavax.net.ssl.keyStore=/etc/solr/ks.p12"))
    }

    @Test
    fun sslClientAuthAndPeerNameProperties() {
        val args = plan(
            *ssl,
            "SOLR_SSL_CLIENT_NEED_AUTH_ENABLED" to "true",
            "SOLR_SSL_CLIENT_WANT_AUTH_ENABLED" to "false",
            "SOLR_SSL_CHECK_PEER_NAME_ENABLED" to "false",
        ).javaArgs
        assertContains(args, "-Dsolr.jetty.ssl.need.client.auth.enabled=true")
        assertContains(args, "-Dsolr.jetty.ssl.want.client.auth.enabled=false")
        assertContains(args, "-Dsolr.ssl.check.peer.name.enabled=false")
        assertContains(args, "-Dsolr.jetty.ssl.sni.host.check.enabled=false")
    }

    @Test
    fun keystoreParentPathIsOnlyNeededWithSecurityManagerAndReload() {
        val withManager = plan(*ssl.filter { it.first != "SOLR_SECURITY_MANAGER_ENABLED" }.toTypedArray(), "SOLR_SECURITY_MANAGER_ENABLED" to "true").javaArgs
        assertContains(withManager, "-Dsolr.jetty.keystoreParentPath=/etc/solr")
        assertFalse(plan(*ssl).javaArgs.any { it.startsWith("-Dsolr.jetty.keystoreParentPath") })
    }

    @Test
    fun passwordsNeverInCommandLine() {
        val plan = plan(*ssl, "SOLR_SSL_CLIENT_KEY_STORE" to "/c/ks", "SOLR_SSL_CLIENT_KEY_STORE_PASSWORD" to "cks-secret")
        val everything = plan.javaArgs + plan.jettyArgs
        for (secret in listOf("ks-secret", "ts-secret", "cks-secret")) {
            assertFalse(everything.any { secret in it }, "$secret leaked into the command line")
        }
        assertEquals("ks-secret", plan.env["SOLR_SSL_KEY_STORE_PASSWORD"])
        assertEquals("ts-secret", plan.env["SOLR_SSL_TRUST_STORE_PASSWORD"])
        assertEquals("cks-secret", plan.env["SOLR_SSL_CLIENT_KEY_STORE_PASSWORD"])
    }

    @Test
    fun passwordsFromTheConfigFileReachTheChildEnvironment() {
        val plan = settingsPlan(
            "solr.ssl.enabled" to "true",
            "solr.ssl.key-store" to "/k",
            "solr.ssl.key-store-password" to "from-file",
        )
        assertEquals("from-file", plan.env["SOLR_SSL_KEY_STORE_PASSWORD"])
    }

    @Test
    fun noSslMeansNoSslProperties() {
        val args = plan("SOLR_SSL_KEY_STORE" to "/etc/solr/ks.p12").javaArgs
        assertFalse(args.any { it.contains("keystore") || it.contains("keyStore") })
        assertTrue(plan("SOLR_SSL_KEY_STORE_PASSWORD" to "x").env.isEmpty())
    }

    // endregion

    // region authentication

    @Test
    fun basicAuthSetsTheClientCustomizer() {
        assertContains(
            plan("SOLR_AUTH_TYPE" to "basic").javaArgs,
            "-Dsolr.solrj.http.jetty.customizer=org.apache.solr.client.solrj.jetty.PreemptiveBasicAuthClientCustomizer",
        )
    }

    @Test
    fun unknownAuthTypeIsRejected() {
        val e = assertFailsWith<IllegalArgumentException> { plan("SOLR_AUTH_TYPE" to "ntlm") }
        assertContains(e.message.orEmpty(), "ntlm")
    }

    @Test
    fun clientBuilderIsIgnoredWhenAuthTypeIsSet() {
        val args = plan("SOLR_AUTH_TYPE" to "basic", "SOLR_AUTH_CLIENT_BUILDER" to "com.example.Custom").javaArgs
        assertFalse(args.any { it.contains("com.example.Custom") })
    }

    @Test
    fun userAsPasswordIsPassedOnUnderSolrsName() {
        val property = "-Dsolr.security.auth.basicauth.allowuseraspassword=true"
        assertContains(plan("SOLR_AUTH_BASIC_USER_AS_PASSWORD_ENABLED" to "true").javaArgs, property)
        assertFalse(property in plan().javaArgs)
    }

    @Test
    fun theClientConfigIsOneArgumentWhateverItsPath() {
        val path = "C:/Program Files/Zoë Solr/basicAuth.conf"
        assertContains(plan("SOLR_AUTH_CLIENT_CONFIG" to path).javaArgs, "-Dsolr.httpclient.config=$path")
    }

    @Test
    fun authOptionsArePassedThrough() {
        assertContains(plan("SOLR_AUTH_OPTIONS" to "-Dbasicauth=solr:SolrRocks").javaArgs, "-Dbasicauth=solr:SolrRocks")
    }

    // endregion
}
