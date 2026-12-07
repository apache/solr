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

package org.apache.solr.cli.commands.snapshot

import com.github.ajalt.clikt.core.Context
import com.github.ajalt.clikt.core.UsageError
import com.github.ajalt.clikt.parameters.options.help
import com.github.ajalt.clikt.parameters.options.option
import com.github.ajalt.clikt.parameters.options.required
import kotlin.time.Clock
import org.apache.solr.cli.collections.backupName

/**
 * Backs up a collection's current state, copying its index files. Exporting a named snapshot
 * needed the non-incremental backup format, which Solr 11 removed.
 */
internal class ExportCommand : SnapshotSubcommand(name = "export") {

    override fun help(context: Context) = "Back up a collection's current state to a directory or backup repository."

    private val snapshot by option("--snapshot-name", metavar = "name", hidden = true)
        .help("No longer supported; passing it fails with an error.")

    private val destDir by option("--dest-dir", metavar = "dir")
        .help("Location to back up to, in the backup repository.")
        .required()

    private val backupRepo by option("--backup-repo-name", metavar = "name")
        .help("Name of the backup repository; the default one if not given.")

    private val asyncId by option("--async-id", metavar = "id")
        .help("Run the backup in the background as the async request with this id.")

    override suspend fun run() {
        if (snapshot != null) {
            throw UsageError(
                "--snapshot-name is no longer supported. Exporting a named snapshot required the non-incremental backup " +
                    "format, which was removed in Solr 11; this command now always backs up the collection's current " +
                    "state. Re-run without --snapshot-name.",
            )
        }
        val name = backupName(collection, Clock.System.now())
        echo("Backing up collection $collection as $name in $destDir")
        withSnapshots("Failed to backup collection meta-data for collection $collection") {
            it.backup(collection, name, destDir, backupRepo, asyncId)
        }
    }
}
