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
import com.github.ajalt.clikt.core.UsageError
import com.github.ajalt.clikt.parameters.groups.provideDelegate
import com.github.ajalt.clikt.parameters.options.default
import com.github.ajalt.clikt.parameters.options.flag
import com.github.ajalt.clikt.parameters.options.help
import com.github.ajalt.clikt.parameters.options.option
import com.github.ajalt.clikt.parameters.types.boolean
import com.github.ajalt.clikt.parameters.types.choice
import kotlinx.io.buffered
import kotlinx.io.files.Path
import kotlinx.io.files.SystemFileSystem
import kotlinx.io.readString
import kotlinx.io.writeString
import org.apache.solr.cli.EchoUtils.debug
import org.apache.solr.cli.auth.TEMPLATE_USERS
import org.apache.solr.cli.auth.disableAuthInConfig
import org.apache.solr.cli.auth.enableAuthInConfig
import org.apache.solr.cli.auth.securityJson
import org.apache.solr.cli.auth.unrewritableAuthSettings
import org.apache.solr.cli.auth.writeOwnerOnly
import org.apache.solr.cli.http.SolrApiError
import org.apache.solr.cli.http.SolrApiException
import org.apache.solr.cli.options.CommonOptions.verboseOption
import org.apache.solr.cli.options.ConnectionOptions
import org.apache.solr.cli.options.confirm
import org.apache.solr.cli.options.yesOption
import org.apache.solr.cli.platform.platform
import org.apache.solr.cli.settings.SettingKeys
import org.apache.solr.cli.settings.cliSettings

private const val SECURITY_JSON = "/security.json"

/** An `auth` subcommand: it changes `security.json` in ZooKeeper and the CLI's config file. */
internal abstract class AuthSubcommand(name: String) : SuspendingCliktCommand(name = name) {

    protected val connection by ConnectionOptions(this)

    protected val configOnly by option("--config-only")
        .help("Only update the config file; leave security.json in ZooKeeper as it is.")
        .flag()

    protected val verbose by verboseOption

    protected abstract val prompt: Boolean

    /** Asks for a username and a password, until neither is empty. */
    protected fun ask(): Pair<String, String> {
        val services = platform()
        var user: String
        do {
            echo("Enter username: ", trailingNewline = false)
            user = services.readLine()?.trim() ?: throw CliktError("No username given.")
        } while (user.isEmpty())
        var password: String
        do {
            password = services.readPassword("Enter password: ")
                ?: throw CliktError("Cannot read a password without a terminal; use --credentials instead.")
        } while (password.isEmpty())
        return user to password
    }

    /** The config file in use (`--config`, `SOLR_CONFIG`), if any. */
    protected val configFile: Path? get() = cliSettings().configPath?.let { Path(platform().absolutePath(it)) }

    protected suspend fun writeSecurityJson(content: (existing: String?) -> String) {
        val zkHost = connection.zkHost()
        connection.zkClient(zkHost).use { zk ->
            val json = content(zk.data(SECURITY_JSON)?.decodeToString())
            debug(verbose) { "Writing security.json to ZooKeeper at $zkHost" }
            zk.write(SECURITY_JSON, json.encodeToByteArray())
        }
    }

    /** The config file, if it exists; fails before anything changes if its auth settings cannot be rewritten. */
    protected fun rewritableConfigFile(): Path? {
        val config = configFile?.takeIf { SystemFileSystem.exists(it) } ?: return null
        val nested = unrewritableAuthSettings(read(config))
        if (nested.isNotEmpty()) {
            throw CliktError(
                "The config file $config sets ${nested.joinToString()} nested below another key, which 'solr auth' cannot rewrite." +
                    " Write them as top-level keys, such as solr.auth.type: basic, or remove them, and run the command again.",
            )
        }
        return config
    }

    protected fun read(path: Path): String = SystemFileSystem.source(path).buffered().use { it.readString() }

    protected fun write(path: Path, text: String) = SystemFileSystem.sink(path).buffered().use { it.writeString(text) }
}

internal class EnableCommand : AuthSubcommand(name = "enable") {

    override fun help(context: Context) =
        "Enable basic authentication: write security.json with a user holding every role, the credentials into basicAuth.conf, " +
            "and the auth settings into the config file."

    private val type by option("--type").help("The authentication mechanism; only basic.").choice("basic").default("basic")

    override val prompt by option("--prompt").help("Ask for the username and password instead of taking --credentials.").flag()

    private val blockUnknown by option("--block-unknown", metavar = "true|false")
        .help("Whether to refuse requests without credentials; true by default. With false, the anonymous user may use what no permission covers.")
        .boolean()
        .default(true)

    private val authConfDir by option("--auth-conf-dir", metavar = "dir")
        .help("Where to write basicAuth.conf, which the Solr nodes read the credentials from; the config file's directory by default.")

    override suspend fun run() {
        check(type == "basic")
        val settings = connection.effectiveSettings()
        val given = settings.getOrNull(SettingKeys.CREDENTIALS)
        allowUserAsPassword = settings[SettingKeys.AUTH_BASIC_USER_AS_PASSWORD_ENABLED]
        if (!prompt && given == null) throw UsageError("Option --credentials or --prompt is required with enable.")
        if (!prompt && ':' !in given!!) throw UsageError("Option --credentials must be in the form user:password.")
        val config = rewritableConfigFile()
        if (!configOnly) {
            writeSecurityJson { existing ->
                if (existing != null && existing.trim().let { it.isNotEmpty() && it != "{}" }) {
                    throw CliktError("Security is already enabled. You can disable it with 'solr auth disable'.")
                }
                val (user, password) = credentials(given)
                securityJson(user, password, blockUnknown)
            }
        }
        val (user, password) = credentials(given)
        updateConfig(config, user, password)
        echo("Successfully enabled basic auth with username [$user] assigned to all roles (superadmin, admin, index, search).")
        if (!configOnly) {
            echo("\nIMPORTANT: The following template users have been created with NO password set and cannot log in until passwords are assigned:")
            TEMPLATE_USERS.filterKeys { it != user }.forEach { (name, roles) -> echo("  - $name  (roles: $roles)") }
            echo("Set their passwords using the Admin UI Security page or the authentication API.")
        }
    }

    private var asked: Pair<String, String>? = null

    private var allowUserAsPassword = false

    /** The user and password: given, or asked for once. */
    private fun credentials(given: String?): Pair<String, String> {
        asked?.let { return it }
        val result = if (prompt) ask() else given!!.substringBefore(':') to given.substringAfter(':')
        if (result.first.isEmpty() || result.second.isEmpty()) throw UsageError("The username and password must not be empty.")
        if (result.first == result.second && !allowUserAsPassword) {
            throw CliktError("The username and password must not be identical. This credential would never authenticate.")
        }
        return result.also { asked = it }
    }

    private fun updateConfig(config: Path?, user: String, password: String) {
        if (config == null) {
            echo(
                (configFile?.let { "The config file $it does not exist, so it was not updated." } ?: "No config file is in use (--config or SOLR_CONFIG).") +
                    " For bin/solr and the Solr nodes it starts to authenticate, set in it:\n" +
                    "  solr.auth.type: basic\n" +
                    "  solr.auth.client-config: \"<file with httpBasicAuthUser=$user and httpBasicAuthPassword=<password>>\"\n" +
                    "bin/solr reads the credentials from that file too; make it readable by its owner only.",
            )
            return
        }
        val dir = authConfDir?.let { Path(platform().absolutePath(it)) } ?: config.parent ?: Path(".")
        val credentialsFile = Path(dir, "basicAuth.conf")
        writeOwnerOnly(credentialsFile.toString(), "httpBasicAuthUser=$user\nhttpBasicAuthPassword=$password")
        debug(verbose) { "Written out credentials file: $credentialsFile" }
        val values = linkedMapOf(
            "solr.auth.type" to "basic",
            "solr.auth.client-config" to credentialsFile.toString(),
        )
        write(config, enableAuthInConfig(read(config), values))
        echo("Updated config file $config")
    }
}

internal class DisableCommand : AuthSubcommand(name = "disable") {

    override fun help(context: Context) = "Disable authentication: empty security.json and comment out the auth settings of the config file."

    override val prompt by option("--prompt")
        .help(
            "Ask for the username and password of an admin, which reach Solr to find its ZooKeeper; " +
                "without --zk-host, needed when Solr refuses requests without credentials and none are configured.",
        )
        .flag()

    private val yes by yesOption()

    override suspend fun run() {
        val config = rewritableConfigFile()
        if (!configOnly) confirm("Disable authentication? Anyone who reaches Solr can then use it.", yes)
        if (prompt) connection.promptedCredentials = ask().let { (user, password) -> "$user:$password" }
        if (!configOnly) {
            try {
                writeSecurityJson { "{}" }
            } catch (e: SolrApiException) {
                if (e.error !is SolrApiError.Unauthorized) throw e
                throw CliktError(
                    "${e.message} To disable auth, give the credentials of an admin with --prompt or --credentials, " +
                        "or ZooKeeper with --zk-host.",
                )
            }
        }
        echo("Security has been disabled.")
        if (config == null) {
            echo("Remove any solr.auth.type, solr.auth.client-config, solr.auth.options and solr.credentials settings from your config file and environment.")
            return
        }
        disableAuthInConfig(read(config))?.let {
            write(config, it)
            echo("Updated config file $config")
        }
    }
}
