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

package org.apache.solr.cli.options

import com.github.ajalt.clikt.core.BaseCliktCommand
import com.github.ajalt.clikt.core.CliktError
import com.github.ajalt.clikt.core.ParameterHolder
import com.github.ajalt.clikt.parameters.options.flag
import com.github.ajalt.clikt.parameters.options.help
import com.github.ajalt.clikt.parameters.options.option
import org.apache.solr.cli.platform.platform

/** `--yes`, which skips [confirm]. */
internal fun ParameterHolder.yesOption() =
    option("--yes").help("Do not ask for confirmation; a command only asks when it runs at a terminal.").flag()

/**
 * Asks [question] at a terminal and fails unless the user answers yes. Does not ask when [yes]
 * is set or no terminal is attached, so scripts run as before.
 */
internal fun BaseCliktCommand<*>.confirm(question: String, yes: Boolean) {
    val platform = platform()
    if (yes || !platform.interactive) return
    echo("$question [y/N] ", trailingNewline = false)
    val answer = platform.readLine()?.trim()?.lowercase()
    if (answer != "y" && answer != "yes") throw CliktError("Aborted; nothing was changed.")
}
