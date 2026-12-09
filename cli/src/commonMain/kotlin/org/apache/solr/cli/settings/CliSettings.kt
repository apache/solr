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

import com.github.ajalt.clikt.core.BaseCliktCommand
import com.github.ajalt.clikt.core.CliktError
import com.github.ajalt.clikt.core.Context
import com.github.ajalt.clikt.core.ParameterHolder
import com.github.ajalt.clikt.parameters.options.Option
import com.github.ajalt.clikt.parameters.options.RawOption
import com.github.ajalt.clikt.parameters.options.option
import com.github.ajalt.clikt.sources.ValueSource
import kotlinx.io.buffered
import kotlinx.io.files.Path
import kotlinx.io.files.SystemFileSystem
import kotlinx.io.readString

/**
 * Connects the settings to Clikt: environment variables are read by Clikt itself (the options
 * declare them, see [settingOption]) and this [ValueSource] adds the config file. The same
 * information is available to code that has no option for a setting through [settings].
 *
 * The config file is only known once the root command has parsed `--config`, which is why
 * [configPath] is set from the root command's `run`.
 */
class CliSettings(
    val env: Map<String, String>,
    private val readFile: (String) -> String = ::readTextFile,
) : ValueSource {

    /** Location of the YAML config file, if any. */
    var configPath: String? = null
        set(value) {
            field = value
            yaml = null
        }

    /** The profile of the config file in use, if any. */
    var profile: String? = null
        set(value) {
            field = value
            yaml = null
        }

    private var yaml: YamlSource? = null

    private val fileSource = object : SettingsSource {
        override fun get(key: String): String? = loadedYaml().get(key)
        override fun unknownEntries(): Map<String, String> = loadedYaml().unknownEntries()
        override fun origin(key: String) = loadedYaml().origin(key)
    }

    /** Keys of the config file that are neither settings of the CLI nor system properties for the node. */
    fun ignoredConfigKeys(): List<String> = loadedYaml().unknownEntries().keys.filterNot { it.startsWith(NODE_PROPERTY_PREFIX) }

    /** All settings, in the order environment variable, config file, default. */
    val settings: Settings = Settings(listOf(EnvSource(env), fileSource))

    override fun getValues(context: Context, option: Option): List<ValueSource.Invocation> {
        val key = option.valueSourceKey ?: return emptyList()
        val value = loadedYaml().get(key) ?: return emptyList()
        return ValueSource.Invocation.just(value, location = "config file")
    }

    private fun loadedYaml(): YamlSource = yaml ?: run {
        val path = configPath
        val source = if (path == null) {
            profile?.let { throw IllegalArgumentException("The profile '$it' needs a config file: name it with --config or SOLR_CONFIG.") }
            YamlSource("")
        } else {
            val text = try {
                readFile(path)
            } catch (e: Exception) {
                throw CliktError("Cannot read config file '$path': ${e.message}")
            }
            YamlSource(text, profile = profile)
        }
        source.also { yaml = it }
    }

    companion object {
        /** Key of the instance in the Clikt context data. */
        const val CONTEXT_KEY = "solr.cli.settings"
    }
}

/** The [CliSettings] of the running command tree. */
/**
 * The settings of the running command tree. Commands that run outside of `runCli` (for example in
 * unit tests) see no environment variables and no config file, only the defaults.
 */
fun BaseCliktCommand<*>.cliSettings(): CliSettings =
    currentContext.data.getOrPut(CliSettings.CONTEXT_KEY) { CliSettings(emptyMap()) } as CliSettings

/** All settings, see [CliSettings.settings]. */
fun BaseCliktCommand<*>.settings(): Settings = cliSettings().settings

/**
 * Declares an option backed by the setting [key]: the flag wins, then the environment variable
 * [SettingKey.envName], then the config file entry [SettingKey.key].
 */
fun ParameterHolder.settingOption(
    vararg names: String,
    key: SettingKey<*>,
    metavar: String? = null,
    hidden: Boolean = false,
): RawOption = option(*names, metavar = metavar, hidden = hidden, envvar = key.envName, valueSourceKey = key.key)

internal fun readTextFile(path: String): String =
    SystemFileSystem.source(Path(path)).buffered().use { it.readString() }
