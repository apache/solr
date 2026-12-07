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

package org.apache.solr.cli.instance

import com.github.ajalt.clikt.parameters.groups.OptionGroup
import com.github.ajalt.clikt.parameters.options.help
import kotlinx.io.files.Path
import org.apache.solr.cli.settings.SettingKeys
import org.apache.solr.cli.settings.Settings
import org.apache.solr.cli.settings.settingOption

/**
 * The options that say where a local Solr lives. Every value resolves flag, environment variable,
 * config file; [context] fills in the defaults.
 *
 * @param settings the settings of the running command, needed lazily as they exist only after parsing
 * @param defaultInstallDir where the launcher's distribution is
 */
internal class InstanceOptions(
    private val settings: () -> Settings,
    private val defaultInstallDir: () -> Path?,
    name: String = "Instance Options",
    help: String = "Where the local Solr installation lives.",
) : OptionGroup(name, help) {

    private val installDir by settingOption("--install-dir", key = SettingKeys.INSTALL_DIR, metavar = "dir", hidden = true)

    private val serverDir by settingOption("--server-dir", key = SettingKeys.SERVER_DIR, metavar = "dir")
        .help("Path to the Solr server directory. Defaults to server in the install directory.")

    private val solrHome by settingOption("--solr-home", key = SettingKeys.HOME, metavar = "dir")
        .help("Solr creates core directories under this directory. Defaults to solr in the server directory.")

    private val dataHome by settingOption("--data-home", key = SettingKeys.DATA_HOME, metavar = "dir")
        .help("Directory for index data. If not set, Solr keeps data in the Solr home.")

    private val logsDir by settingOption("--logs-dir", key = SettingKeys.LOGS_DIR, metavar = "dir")
        .help("Directory for log files. Defaults to logs in the server directory.")

    private val pidDir by settingOption("--pid-dir", key = SettingKeys.PID_DIR, metavar = "dir", hidden = true)

    /** The settings with the options that were given applied; [extra] (canonical key to value) wins. */
    fun effectiveSettings(extra: Map<String, String> = emptyMap()): Settings {
        val explicit = mapOf(
            SettingKeys.INSTALL_DIR.key to installDir,
            SettingKeys.SERVER_DIR.key to serverDir,
            SettingKeys.HOME.key to solrHome,
            SettingKeys.DATA_HOME.key to dataHome,
            SettingKeys.LOGS_DIR.key to logsDir,
            SettingKeys.PID_DIR.key to pidDir,
        ).mapNotNull { (key, value) -> value?.let { key to it } }.toMap() + extra
        return settings().withOverrides(explicit)
    }

    /** Resolves the instance; [extra] (canonical key to value) wins over the options and settings. */
    fun context(extra: Map<String, String> = emptyMap()): InstanceContext =
        InstanceResolver(effectiveSettings(extra), defaultInstallDir()).local()
}
