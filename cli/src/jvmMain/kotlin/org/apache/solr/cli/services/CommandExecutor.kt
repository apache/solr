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

import java.nio.file.Path
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext

/**
 * Collection of functions that allow the execution of commands.
 */
object CommandExecutor {

    /**
     * Launches the [command] inside the given [workingDir] in a managed IO coroutine.
     *
     * This is more of a "managed" execution, rather than a "foreground" execution in terms of
     * threads and coroutines.
     *
     * @param command Command arguments to pass to the process builder.
     * @param workingDir Working directory in which the process should be executed.
     */
    suspend fun executeInForeground(
        command: Array<String>,
        workingDir: Path? = null,
    ): Result<Unit> = withContext(Dispatchers.IO) {
        try {
            val process = with(ProcessBuilder(*command)) {
                if (workingDir != null) directory(workingDir.toFile())
                inheritIO() // Redirects I/O so Ctrl+C works
                start()
            }

            // Wait for the process to complete
            process.waitFor()
            Result.success(Unit)
        } catch (exception: Exception) {
            Result.failure(exception)
        }
    }
}
