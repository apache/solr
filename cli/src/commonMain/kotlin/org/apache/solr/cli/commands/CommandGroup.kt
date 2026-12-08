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
import com.github.ajalt.clikt.core.PrintHelpMessage

/** Exit code of a command that is incomplete, such as a group without its subcommand. */
const val INCOMPLETE_COMMAND = 2

/** A command that only groups subcommands: run without one, it prints its help and exits [INCOMPLETE_COMMAND]. */
abstract class CommandGroup(name: String) : SuspendingCliktCommand(name = name) {

    override val invokeWithoutSubcommand = true

    override suspend fun run() {
        if (currentContext.invokedSubcommand == null) {
            throw PrintHelpMessage(currentContext, error = true, statusCode = INCOMPLETE_COMMAND)
        }
    }
}
