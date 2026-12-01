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
package org.apache.solr.handler.admin.api;

import static org.apache.solr.handler.ReplicationHandler.ERR_STATUS;
import static org.apache.solr.security.PermissionNameProvider.Name.CORE_EDIT_PERM;
import static org.apache.solr.security.PermissionNameProvider.Name.CORE_READ_PERM;

import io.swagger.v3.oas.annotations.parameters.RequestBody;
import jakarta.inject.Inject;
import java.io.IOException;
import java.lang.invoke.MethodHandles;
import java.util.function.Consumer;
import org.apache.solr.api.JerseyResource;
import org.apache.solr.client.api.endpoint.ReplicationBackupApis;
import org.apache.solr.client.api.model.ReplicationBackupRequestBody;
import org.apache.solr.client.api.model.ReplicationBackupResponse;
import org.apache.solr.client.api.model.ReplicationRestoreRequestBody;
import org.apache.solr.client.api.model.ReplicationRestoreResponse;
import org.apache.solr.client.api.model.RestoreStatusResponse;
import org.apache.solr.client.api.model.SolrJerseyResponse;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.util.NamedList;
import org.apache.solr.core.SolrCore;
import org.apache.solr.handler.ReplicationHandler;
import org.apache.solr.handler.ReplicationHandler.ReplicationHandlerConfig;
import org.apache.solr.jersey.PermissionName;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * v2 API implementation for replication-handler based backup creation, restore, and deletion.
 *
 * <p>This is the main backup functionality available to 'standalone' users.
 */
public class SnapshotBackupAPI extends JerseyResource implements ReplicationBackupApis {

  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());
  private final SolrCore solrCore;
  private final ReplicationHandlerConfig replicationHandlerConfig;

  @Inject
  public SnapshotBackupAPI(SolrCore solrCore, ReplicationHandlerConfig replicationHandlerConfig) {
    this.solrCore = solrCore;
    this.replicationHandlerConfig = replicationHandlerConfig;
  }

  /**
   * This API (POST /api/cores/coreName/replication/backups {...}) is analogous to the v1
   * /solr/coreName/replication?command=backup
   */
  @Override
  @PermissionName(CORE_EDIT_PERM)
  public ReplicationBackupResponse createBackup(
      @RequestBody ReplicationBackupRequestBody backupReplicationPayload) {
    ensureRequiredRequestBodyProvided(backupReplicationPayload);
    return doBackup(backupReplicationPayload);
  }

  @Override
  @PermissionName(CORE_EDIT_PERM)
  public SolrJerseyResponse deleteBackup(String name, String location, String repository) {
    ensureRequiredParameterProvided("name", name);
    final var replicationHandler =
        (ReplicationHandler) solrCore.getRequestHandler(ReplicationHandler.PATH);
    replicationHandler.deleteBackup(name, location, repository);
    return instantiateJerseyResponse(SolrJerseyResponse.class);
  }

  /**
   * This API (POST /api/cores/coreName/replication/restore {...}) is analogous to the v1
   * /solr/coreName/replication?command=restore
   */
  @Override
  @PermissionName(CORE_EDIT_PERM)
  public ReplicationRestoreResponse restoreIndex(ReplicationRestoreRequestBody requestBody)
      throws IOException {
    return doRestoreIndex(requestBody, true);
  }

  /**
   * Starts a restore. {@code requireExistingBackup} lets the v1 API keep its behavior of reporting
   * a missing backup only through the restore status.
   */
  public ReplicationRestoreResponse doRestoreIndex(
      ReplicationRestoreRequestBody requestBody, boolean requireExistingBackup) throws IOException {
    final ReplicationRestoreRequestBody body =
        requestBody == null ? new ReplicationRestoreRequestBody() : requestBody;
    final var replicationHandler =
        (ReplicationHandler) solrCore.getRequestHandler(ReplicationHandler.PATH);
    final ReplicationRestoreResponse response =
        instantiateJerseyResponse(ReplicationRestoreResponse.class);
    response.snapshotName =
        replicationHandler.restore(
            body.name, body.location, body.repository, requireExistingBackup);
    return response;
  }

  @Override
  @PermissionName(CORE_READ_PERM)
  public RestoreStatusResponse fetchRestoreStatus() {
    final var replicationHandler =
        (ReplicationHandler) solrCore.getRequestHandler(ReplicationHandler.PATH);
    return replicationHandler.getRestoreStatusResponse();
  }

  private ReplicationBackupResponse doBackup(
      ReplicationBackupRequestBody backupReplicationPayload) {
    ReplicationBackupResponse response = instantiateJerseyResponse(ReplicationBackupResponse.class);
    int numberToKeep = backupReplicationPayload.numberToKeep;
    int numberBackupsToKeep = replicationHandlerConfig.getNumberBackupsToKeep();
    String location = backupReplicationPayload.location;
    String repoName = backupReplicationPayload.repository;
    String commitName = backupReplicationPayload.commitName;
    String name = backupReplicationPayload.name;
    final var replicationHandler =
        (ReplicationHandler) solrCore.getRequestHandler(ReplicationHandler.PATH);
    Consumer<NamedList<?>> resultConsumer =
        result -> {
          // Only the status reported while handling this request belongs in its response; later
          // updates come from the background snapshot thread after the response has been sent.
          if (response.result == null) {
            response.result = result;
          }
          replicationHandler.setSnapShootDetails(result);
        };
    try {
      doSnapShoot(
          numberToKeep,
          numberBackupsToKeep,
          location,
          repoName,
          commitName,
          name,
          solrCore,
          resultConsumer);
      response.status = ReplicationHandler.OK_STATUS;
    } catch (SolrException e) {
      throw e;
    } catch (Exception e) {
      log.error("Exception while creating a snapshot", e);
      reportErrorOnResponse(
          response, "Error encountered while creating a snapshot: " + e.getMessage(), e);
    }
    return response;
  }

  /** Separate method helps with testing */
  protected void doSnapShoot(
      int numberToKeep,
      int numberBackupsToKeep,
      String location,
      String repoName,
      String commitName,
      String name,
      SolrCore solrCore,
      Consumer<NamedList<?>> resultConsumer)
      throws IOException {
    ReplicationHandler.doSnapShoot(
        numberToKeep,
        numberBackupsToKeep,
        location,
        repoName,
        commitName,
        name,
        solrCore,
        resultConsumer);
  }

  private static void reportErrorOnResponse(
      ReplicationBackupResponse response, String message, Exception e) {
    response.status = ERR_STATUS;
    response.message = message;
    if (e != null) {
      response.exception = e;
    }
  }
}
