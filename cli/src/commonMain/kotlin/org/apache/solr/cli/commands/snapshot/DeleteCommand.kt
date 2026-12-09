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
import org.apache.solr.cli.EchoUtils.success
import org.apache.solr.cli.options.confirm
import org.apache.solr.cli.options.yesOption

/** Deletes a named snapshot of a collection. */
internal class DeleteCommand : SnapshotSubcommand(name = "delete") {

    override fun help(context: Context) = "Delete a snapshot of a collection."

    private val snapshot by snapshotNameOption()

    private val yes by yesOption()

    override suspend fun run() {
        confirm("Delete snapshot $snapshot of collection $collection?", yes)
        val deleted = withSnapshots("Failed to delete a snapshot with name $snapshot for collection $collection") { it.delete(collection, snapshot) }
        if (deleted) {
            success("Successfully deleted snapshot with name $snapshot for collection $collection")
        } else {
            echo("Snapshot with name $snapshot does not exist for collection $collection; nothing to delete.")
        }
    }
}
