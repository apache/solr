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

package org.apache.solr.cli.services

import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import org.apache.solr.cli.platform.ExecutableFinder
import org.apache.solr.cli.platform.platformServices

/**
 * Checker that holds functions for checking The existence of commands in various ways.
 */
object CommandChecker {

    /**
     * Checks whether a [command] exists.
     *
     * @param command The command to check.
     * @return Whether the command exists or not. Result fails with error if checking fails
     * with an error.
     */
    suspend fun commandExists(
        command: String,
        finder: ExecutableFinder = platformServices().executables,
    ): Result<Boolean> = getCommandPath(command, finder).map { it != null }

    /**
     * Fetches a [command]'s full path.
     *
     * @param command The command to retrieve the path.
     * @return The full path of the command or null if the command was not found. Result is failure
     * if the command is blank.
     */
    suspend fun getCommandPath(
        command: String,
        finder: ExecutableFinder = platformServices().executables,
    ): Result<String?> = withContext(Dispatchers.IO) {
        if (command.isBlank()) return@withContext Result.failure(
            IllegalArgumentException("Command $command cannot be empty."),
        )
        runCatching { finder.find(command) }
    }
}
