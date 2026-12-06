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
package org.apache.solr.client.api.endpoint;

import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.parameters.RequestBody;
import jakarta.ws.rs.DELETE;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.PathParam;
import jakarta.ws.rs.QueryParam;
import java.io.IOException;
import org.apache.solr.client.api.model.ReplicationBackupRequestBody;
import org.apache.solr.client.api.model.ReplicationBackupResponse;
import org.apache.solr.client.api.model.ReplicationRestoreRequestBody;
import org.apache.solr.client.api.model.ReplicationRestoreResponse;
import org.apache.solr.client.api.model.RestoreStatusResponse;
import org.apache.solr.client.api.model.SolrJerseyResponse;
import org.apache.solr.client.api.util.CoreApiParameters;

/**
 * V2 endpoint for Backup API used for User-Managed clusters and Single-Node Installation.
 *
 * @see ReplicationApis
 */
@Path("/cores/{coreName}/replication")
public interface ReplicationBackupApis {

  @POST
  @CoreApiParameters
  @Path("/backups")
  @Operation(
      operationId = "replicationBackups_createBackup",
      summary = "Create a backup of a single core using Solr's 'Replication Handler'",
      operationId = "createReplicationBackup",
      tags = {"replication-backups"})
  ReplicationBackupResponse createBackup(
      @RequestBody(description = "Describes the backup to create")
          ReplicationBackupRequestBody backupReplicationPayload);

  @DELETE
  @CoreApiParameters
  @Path("/backups/{name}")
  @Operation(
      summary = "Delete a backup which was taken via Solr's 'Replication Handler'",
      tags = {"replication-backups"})
  SolrJerseyResponse deleteBackup(
      @Parameter(description = "Name of the backup to delete", required = true) @PathParam("name")
          String name,
      @Parameter(description = "location of the backup") @QueryParam("location") String location,
      @Parameter(description = "name of the backup repository") @QueryParam("repository")
          String repository);

  @POST
  @CoreApiParameters
  @Path("/restore")
  @Operation(
      summary = "Restore the index of the specified core from a backup.",
      description = "Restore runs in the background; use the restore status API to track progress",
      tags = {"replication-backups"})
  ReplicationRestoreResponse restoreIndex(
      @RequestBody(description = "Identifies the backup to restore")
          ReplicationRestoreRequestBody requestBody)
      throws IOException;

  @GET
  @CoreApiParameters
  @Path("/restore/status")
  @Operation(
      summary = "Return the status of the most recent restore operation.",
      tags = {"replication-backups"})
  RestoreStatusResponse fetchRestoreStatus();
}
