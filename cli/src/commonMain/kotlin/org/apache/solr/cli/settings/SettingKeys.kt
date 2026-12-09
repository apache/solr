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

package org.apache.solr.cli.settings

/**
 * Every setting of the CLI. Keys and environment variables follow one rule set (see [SettingKey]):
 * the environment variable is the key upper-cased with `.`/`-` replaced by `_`, boolean keys end
 * in `.enabled`, and no key is also the parent of another key.
 *
 * Renames compared to the legacy scripts are listed in `cli/CHANGES.md`.
 */
object SettingKeys {

    private val registry = mutableListOf<SettingKey<*>>()

    /** All keys, for documentation and validation. */
    val all: List<SettingKey<*>> get() = registry

    private fun <T> reg(key: SettingKey<T>): SettingKey<T> = key.also { registry += it }

    // region CLI behavior and connection
    val CONFIG = reg(SettingKey.string("solr.config"))

    /** The profile of the config file to use: its entries win over the file's top-level ones. */
    val PROFILE = reg(SettingKey.string("solr.profile"))
    val URL = reg(SettingKey.string("solr.url"))
    val CREDENTIALS = reg(SettingKey.string("solr.credentials"))
    val HTTP_TIMEOUT_MS = reg(SettingKey.int("solr.http.timeout", 30_000))
    // endregion

    // region Installation, directories
    val INSTALL_DIR = reg(SettingKey.string("solr.install.dir"))
    val INSTALL_SYM_DIR = reg(SettingKey.string("solr.install.sym-dir"))
    val SERVER_DIR = reg(SettingKey.string("solr.server.dir"))
    val HOME = reg(SettingKey.string("solr.home"))
    val DATA_HOME = reg(SettingKey.string("solr.data.home"))
    val LOGS_DIR = reg(SettingKey.string("solr.logs.dir"))
    val PID_DIR = reg(SettingKey.string("solr.pid.dir"))
    val DEFAULT_CONFDIR = reg(SettingKey.string("solr.default.confdir"))
    val JETTY_HOME = reg(SettingKey.string("solr.jetty.home"))
    // endregion

    // region Network
    val HOST = reg(SettingKey.string("solr.host", "127.0.0.1"))
    val PORT = reg(SettingKey.int("solr.port", 8983))
    val BIND_HOST = reg(SettingKey.string("solr.bind.host"))
    val ADVERTISE_HOST = reg(SettingKey.string("solr.advertise.host"))
    val ADVERTISE_PORT = reg(SettingKey.int("solr.advertise.port"))
    val ADMIN_ENABLED = reg(SettingKey.boolean("solr.admin.enabled", true))
    val NEW_UI_ENABLED = reg(SettingKey.boolean("solr.features.experimental.new-ui.enabled", true))
    val JETTY_GRACEFUL_ENABLED = reg(SettingKey.boolean("solr.jetty.graceful.enabled", false))
    val GZIP_ENABLED = reg(SettingKey.boolean("solr.gzip.enabled", true))
    val REQUESTLOG_ENABLED = reg(SettingKey.boolean("solr.requestlog.enabled", true))
    // endregion

    // region Lifecycle
    val STOP_KEY = reg(SettingKey.string("solr.stop.key", "SolrRocks"))
    val STOP_PORT = reg(SettingKey.int("solr.stop.port"))
    val STOP_WAIT_SECONDS = reg(SettingKey.int("solr.stop.wait", 180))
    val START_WAIT_SECONDS = reg(SettingKey.int("solr.start.wait", 180))
    val TIMEZONE = reg(SettingKey.string("solr.timezone", "UTC"))
    val CORES_DELETE_UNKNOWN_ENABLED = reg(SettingKey.boolean("solr.cores.delete-unknown.enabled", false))
    val SOLR_XML_REQUIRED_ENABLED = reg(SettingKey.boolean("solr.solr-xml.required.enabled", false))
    val MODULES = reg(SettingKey.list("solr.modules"))
    val PLACEMENT_PLUGIN_ENABLED = reg(SettingKey.boolean("solr.plugins.placement.enabled", false))
    val PLACEMENT_PLUGIN_MODE = reg(SettingKey.string("solr.plugins.placement.mode", "simple"))
    val REMOTE_STREAMING_ENABLED = reg(SettingKey.boolean("solr.features.remote-streaming.enabled", false))
    val REMOTE_STREAMING_MODE = reg(SettingKey.string("solr.features.remote-streaming.mode"))
    val STREAM_BODY_ENABLED = reg(SettingKey.boolean("solr.features.stream-body.enabled", false))
    // endregion

    // region ZooKeeper
    val ZK_HOST = reg(SettingKey.string("solr.zk.host"))
    val ZK_CLIENT_TIMEOUT_MS = reg(SettingKey.int("solr.zk.client-timeout", 30_000))
    val ZK_CREATE_CHROOT_ENABLED = reg(SettingKey.boolean("solr.zk.create-chroot.enabled", false))
    val ZK_EMBEDDED_HOST = reg(SettingKey.string("solr.zk.embedded.host", "127.0.0.1"))
    val ZK_EMBEDDED_ENABLED = reg(SettingKey.boolean("solr.zk.embedded.enabled", true))

    /**
     * `-D` options naming the ZooKeeper credentials and ACL providers and their accounts, such as
     * `-DzkACLProvider=...DigestZkACLProvider`; the CLI and SolrCloud nodes both use them.
     */
    val ZK_CREDS_AND_ACLS = reg(SettingKey.list("solr.zk.creds-and-acls"))
    // endregion

    // region Java
    val JAVA_HOME = reg(SettingKey.string("solr.java.home"))
    val HEAP = reg(SettingKey.string("solr.heap"))
    val HEAP_DUMP_ENABLED = reg(SettingKey.boolean("solr.heap-dump.enabled", false))
    val HEAP_DUMP_DIR = reg(SettingKey.string("solr.heap-dump.dir"))
    val JAVA_MEMORY = reg(SettingKey.string("solr.java.memory"))
    val JAVA_STACK_SIZE = reg(SettingKey.string("solr.java.stack-size", "256k"))
    val GC_OPTIONS = reg(SettingKey.list("solr.java.gc.options"))
    val GC_LOG_OPTIONS = reg(SettingKey.list("solr.java.gc.log.options"))
    val OPTS = reg(SettingKey.list("solr.opts"))
    val TOOL_OPTS = reg(SettingKey.list("solr.tool.opts"))
    val INTERNAL_OPTS = reg(SettingKey.list("solr.internal-opts"))
    val LOG_LEVEL = reg(SettingKey.string("solr.log.level", "INFO"))
    val LOG4J_PROPS = reg(SettingKey.string("solr.log4j.props"))
    val JMX_ENABLED = reg(SettingKey.boolean("solr.jmx.enabled", false))
    val JMX_RMI_PORT = reg(SettingKey.int("solr.jmx.rmi.port"))
    val ULIMIT_CHECKS_ENABLED = reg(SettingKey.boolean("solr.ulimit.checks.enabled", true))
    val ULIMIT_RECOMMENDED_OPEN_FILES = reg(SettingKey.long("solr.ulimit.recommended.open-files", 65_000))
    val ULIMIT_RECOMMENDED_MAX_PROCESSES = reg(SettingKey.long("solr.ulimit.recommended.max-processes", 65_000))
    val ULIMIT_RECOMMENDED_MAX_MEMORY = reg(SettingKey.long("solr.ulimit.recommended.max-memory", -1))
    val ULIMIT_RECOMMENDED_VIRTUAL_MEMORY = reg(SettingKey.long("solr.ulimit.recommended.virtual-memory", -1))
    // endregion

    // region Security
    val AUTH_TYPE = reg(SettingKey.string("solr.auth.type"))
    val AUTH_OPTIONS = reg(SettingKey.string("solr.auth.options"))

    /** The properties file with the credentials the nodes and the CLI send: `httpBasicAuthUser` and `httpBasicAuthPassword`. */
    val AUTH_CLIENT_CONFIG = reg(SettingKey.string("solr.auth.client-config"))
    val AUTH_CLIENT_BUILDER = reg(SettingKey.string("solr.auth.client.builder"))
    val ACLS_ALLOW = reg(SettingKey.list("solr.security.acls.allow"))
    val ACLS_DENY = reg(SettingKey.list("solr.security.acls.deny"))
    val SECURITY_MANAGER_ENABLED = reg(SettingKey.boolean("solr.security.manager.enabled"))

    /** MIME types, comma separated, that a configset upload refuses; Solr's own property of the same name. */
    val CONFIGSET_FORBIDDEN_MIMETYPES = reg(
        SettingKey.string(
            "solr.configset.upload.mimetypes.forbidden",
            "application/x-java-applet,application/zip,application/x-tar,text/x-shellscript",
        ),
    )

    /** Whether a basic-auth user may have their username as password; Solr's `solr.security.auth.basicauth.allowuseraspassword`. */
    val AUTH_BASIC_USER_AS_PASSWORD_ENABLED = reg(SettingKey.boolean("solr.auth.basic.user-as-password.enabled", false))
    // endregion

    // region SSL
    val SSL_ENABLED = reg(SettingKey.boolean("solr.ssl.enabled", false))
    val SSL_PORT = reg(SettingKey.int("solr.ssl.port"))
    val SSL_KEY_STORE = reg(SettingKey.string("solr.ssl.key-store"))
    val SSL_KEY_STORE_PASSWORD = reg(SettingKey.string("solr.ssl.key-store-password"))
    val SSL_KEY_STORE_TYPE = reg(SettingKey.string("solr.ssl.key-store-type", "PKCS12"))
    val SSL_TRUST_STORE = reg(SettingKey.string("solr.ssl.trust-store"))
    val SSL_TRUST_STORE_PASSWORD = reg(SettingKey.string("solr.ssl.trust-store-password"))
    val SSL_TRUST_STORE_TYPE = reg(SettingKey.string("solr.ssl.trust-store-type", "PKCS12"))
    val SSL_RELOAD_ENABLED = reg(SettingKey.boolean("solr.ssl.reload.enabled", true))
    val SSL_CHECK_PEER_NAME_ENABLED = reg(SettingKey.boolean("solr.ssl.check-peer-name.enabled"))
    val SSL_CLIENT_NEED_AUTH_ENABLED = reg(SettingKey.boolean("solr.ssl.client.need-auth.enabled"))
    val SSL_CLIENT_WANT_AUTH_ENABLED = reg(SettingKey.boolean("solr.ssl.client.want-auth.enabled"))
    val SSL_CLIENT_HOSTNAME_VERIFICATION_ENABLED =
        reg(SettingKey.boolean("solr.ssl.client.hostname-verification.enabled", true))
    val SSL_CLIENT_KEY_STORE = reg(SettingKey.string("solr.ssl.client.key-store"))
    val SSL_CLIENT_KEY_STORE_PASSWORD = reg(SettingKey.string("solr.ssl.client.key-store-password"))
    val SSL_CLIENT_KEY_STORE_TYPE = reg(SettingKey.string("solr.ssl.client.key-store-type"))
    val SSL_CLIENT_TRUST_STORE = reg(SettingKey.string("solr.ssl.client.trust-store"))
    val SSL_CLIENT_TRUST_STORE_PASSWORD = reg(SettingKey.string("solr.ssl.client.trust-store-password"))
    val SSL_CLIENT_TRUST_STORE_TYPE = reg(SettingKey.string("solr.ssl.client.trust-store-type"))
    // endregion
}
