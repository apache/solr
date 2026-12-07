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

import com.github.ajalt.clikt.parameters.groups.OptionGroup
import com.github.ajalt.clikt.parameters.options.default
import com.github.ajalt.clikt.parameters.options.flag
import com.github.ajalt.clikt.parameters.options.help
import com.github.ajalt.clikt.parameters.options.multiple
import com.github.ajalt.clikt.parameters.options.option
import com.github.ajalt.clikt.parameters.options.switch
import com.github.ajalt.clikt.parameters.types.int
import com.github.ajalt.clikt.parameters.types.restrictTo
import org.apache.solr.cli.domain.SolrMode
import org.apache.solr.cli.settings.SettingKeys
import org.apache.solr.cli.settings.settingOption

/** How a Solr node is started; shared by `start`, `start example` and `restart`. */
internal class StartOptions : OptionGroup("Start Options") {

    val port by settingOption("-p", "--port", key = SettingKeys.PORT, metavar = "port")
        .int()
        .restrictTo(0, MAX_PORT)
        .help("Specify the port to start the Solr HTTP listener on.")

    val host by settingOption("--host", key = SettingKeys.ADVERTISE_HOST, metavar = "host")
        .help("Specify the hostname for this Solr instance.")

    val zkHost by settingOption("-z", "--zk-host", key = SettingKeys.ZK_HOST, metavar = "url")
        .help("ZooKeeper connection string; ignored in user-managed mode. Without it, an embedded ZooKeeper starts.")

    val memory by settingOption("-m", "--memory", key = SettingKeys.HEAP, metavar = "size")
        .help("Sets the min (-Xms) and max (-Xmx) heap size for the JVM, such as: -m 4g. Defaults to 512m.")

    val mode by option()
        .switch("--cloud" to SolrMode.Cloud, "--user-managed" to SolrMode.UserManaged)
        .default(SolrMode.Cloud)
        .help("Start Solr in SolrCloud mode (default) or in user-managed (standalone) mode.")

    val jvmOptions by option("--jvm-opts", metavar = "opts")
        .multiple()
        .help("Additional parameters for the JVM, quoted, such as: --jvm-opts \"-Dfoo=bar -Xss512k\".")

    val systemProperties by option("-D", metavar = "key=value")
        .multiple()
        .help("A Java system property for Solr, such as -Dsolr.modules=sql; may be repeated.")

    val jettyConfig by option("-j", "--jetty-config", metavar = "opts")
        .help("Additional parameters for Jetty, quoted.")

    val foreground by option("-f", "--foreground")
        .flag()
        .help("Start Solr in the foreground; default starts it in the background and writes its output to solr-<port>-console.log.")

    val startWait by settingOption("--wait", key = SettingKeys.START_WAIT_SECONDS, metavar = "seconds")
        .int()
        .help("Seconds to wait for Solr to answer after it was started.")

    val force by option("--force")
        .flag()
        .help("Start Solr even if it is run as root.")

    val verbose by option("--verbose")
        .flag()
        .help("Print what is being done.")

    val quiet by option("-q", "--quiet")
        .flag()
        .help("Set the default log level of Solr to WARN instead of INFO.")

    /** The options that were given, as canonical setting key to value. */
    fun overrides(): Map<String, String> = buildMap {
        port?.let { put(SettingKeys.PORT.key, it.toString()) }
        host?.let { put(SettingKeys.ADVERTISE_HOST.key, it) }
        zkHost?.let { put(SettingKeys.ZK_HOST.key, it) }
        memory?.let { put(SettingKeys.HEAP.key, it) }
        startWait?.let { put(SettingKeys.START_WAIT_SECONDS.key, it.toString()) }
        if (quiet) put(SettingKeys.LOG_LEVEL.key, "WARN")
    }

    /** The `--jvm-opts` values split into arguments, then the `-D` system properties. */
    fun jvmArguments(): List<String> = jvmOptions.flatMap(::words) + systemProperties.map { "-D$it" }

    /** The `--jetty-config` value split into arguments. */
    fun jettyArguments(): List<String> = jettyConfig?.let(::words).orEmpty()

    private companion object {
        const val MAX_PORT = 65_535

        fun words(text: String): List<String> = text.split(Regex("""\s+""")).filter { it.isNotEmpty() }
    }
}
