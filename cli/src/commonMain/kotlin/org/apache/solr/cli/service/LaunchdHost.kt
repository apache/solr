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

package org.apache.solr.cli.service

/** What `service install` needs of a macOS host to set up a launchd agent of the current user. */
interface LaunchdHost {
    /** The home directory of the current user. */
    val homeDir: String

    /** The numeric id of the current user, for the `gui/<uid>` domain of launchd. */
    val uid: Long

    fun exists(path: String): Boolean
    fun createDirectories(path: String)
    fun write(path: String, text: String)
    fun read(path: String): String
    fun copy(from: String, to: String)
    fun delete(path: String)

    /** Runs `launchctl` with [args]; returns whether it succeeded, with its output. */
    fun launchctl(vararg args: String): Pair<Boolean, String>
}

/**
 * The property list of a launchd agent that runs Solr in the foreground, so that launchd sees it
 * and starts it again if it fails; `bin/solr` reads its settings from [configFile].
 */
class LaunchAgent(
    val label: String,
    val installDir: String,
    val configFile: String,
    val workDir: String,
    val logFile: String,
    val environment: Map<String, String> = emptyMap(),
) {
    fun render(): String = buildString {
        appendLine("""<?xml version="1.0" encoding="UTF-8"?>""")
        appendLine("""<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">""")
        appendLine("<!-- Written by 'solr service install' -->")
        appendLine("""<plist version="1.0">""")
        appendLine("<dict>")
        key("Label").string(label)
        key("ProgramArguments")
        appendLine("  <array>")
        listOf("$installDir/bin/solr", "start", "--foreground").forEach { appendLine("    <string>${xml(it)}</string>") }
        appendLine("  </array>")
        key("EnvironmentVariables")
        appendLine("  <dict>")
        (mapOf("SOLR_CONFIG" to configFile) + environment).forEach { (k, v) ->
            appendLine("    <key>${xml(k)}</key><string>${xml(v)}</string>")
        }
        appendLine("  </dict>")
        key("WorkingDirectory").string(workDir)
        key("RunAtLoad"); appendLine("  <true/>")
        key("KeepAlive"); appendLine("  <dict><key>SuccessfulExit</key><false/></dict>")
        key("ThrottleInterval"); appendLine("  <integer>10</integer>")
        key("ExitTimeOut"); appendLine("  <integer>180</integer>")
        key("SoftResourceLimits"); appendLine("  <dict><key>NumberOfFiles</key><integer>65000</integer></dict>")
        key("StandardOutPath").string(logFile)
        key("StandardErrorPath").string(logFile)
        appendLine("</dict>")
        appendLine("</plist>")
    }

    private fun StringBuilder.key(name: String): StringBuilder = append("  <key>").append(name).append("</key>\n")
    private fun StringBuilder.string(value: String) = append("  <string>").append(xml(value)).append("</string>\n")
    private fun xml(s: String) = s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
}

/** The installation that the agent property list [plist] starts, `null` if it names none. */
fun launchAgentInstallDir(plist: String): String? =
    Regex("""<string>([^<]+)/bin/solr</string>""").find(plist)?.groupValues?.get(1)?.replace("&lt;", "<")?.replace("&gt;", ">")?.replace("&amp;", "&")

/** Whether [path] is absolute and has nothing a JVM option or YAML would read differently: no spaces, quotes, `%` or `\`. */
fun isSafeAgentPath(path: String): Boolean =
    path.startsWith("/") && Regex("""[A-Za-z0-9._@+/~-]+""").matches(path) && path.split('/').none { it == "." || it == ".." }
