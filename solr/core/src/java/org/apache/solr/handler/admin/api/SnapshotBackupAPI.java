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

import static org.apache.solr.common.params.CommonParams.NAME;
import static org.apache.solr.common.params.CoreAdminParams.BACKUP_LOCATION;
import static org.apache.solr.common.params.CoreAdminParams.BACKUP_REPOSITORY;
import static org.apache.solr.handler.ReplicationHandler.ERR_STATUS;
import static org.apache.solr.handler.ReplicationHandler.EXCEPTION;
import static org.apache.solr.handler.ReplicationHandler.MESSAGE;
import static org.apache.solr.handler.ReplicationHandler.OK_STATUS;
import static org.apache.solr.handler.admin.api.ReplicationAPIBase.STATUS;
import static org.apache.solr.security.PermissionNameProvider.Name.CORE_EDIT_PERM;
import static org.apache.solr.security.PermissionNameProvider.Name.CORE_READ_PERM;

import io.swagger.v3.oas.annotations.parameters.RequestBody;
import jakarta.inject.Inject;
import java.io.IOException;
import java.lang.invoke.MethodHandles;
import java.net.URI;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.Future;
import java.util.function.Consumer;
import org.apache.solr.api.JerseyResource;
import org.apache.solr.client.api.endpoint.ReplicationBackupApis;
import org.apache.solr.client.api.model.ReplicationBackupRequestBody;
import org.apache.solr.client.api.model.ReplicationBackupResponse;
import org.apache.solr.client.api.model.ReplicationRestoreRequestBody;
import org.apache.solr.client.api.model.ReplicationRestoreResponse;
import org.apache.solr.client.api.model.RestoreStatusResponse;
import org.apache.solr.client.api.model.RestoreStatusResponse.RestoreState;
import org.apache.solr.client.api.model.RestoreStatusResponse.RestoreStatus;
import org.apache.solr.client.api.model.SolrJerseyResponse;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.SolrException.ErrorCode;
import org.apache.solr.common.params.SolrParams;
import org.apache.solr.common.util.NamedList;
import org.apache.solr.core.CoreContainer;
import org.apache.solr.core.SolrCore;
import org.apache.solr.core.backup.repository.BackupRepository;
import org.apache.solr.core.backup.repository.LocalFileSystemRepository;
import org.apache.solr.handler.OldBackupDirectory;
import org.apache.solr.handler.ReplicationHandler;
import org.apache.solr.handler.ReplicationHandler.ReplicationHandlerConfig;
import org.apache.solr.handler.RestoreCore;
import org.apache.solr.handler.SnapShooter;
import org.apache.solr.handler.api.V2ApiUtils;
import org.apache.solr.jersey.PermissionName;
import org.apache.solr.response.SolrQueryResponse;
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
    doDeleteBackup(name, location, repository);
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
    final ReplicationRestoreResponse response =
        instantiateJerseyResponse(ReplicationRestoreResponse.class);
    response.snapshotName =
        doRestore(requestBody == null ? new ReplicationRestoreRequestBody() : requestBody, true);
    return response;
  }

  @Override
  @PermissionName(CORE_READ_PERM)
  public RestoreStatusResponse fetchRestoreStatus() {
    final ReplicationHandler replicationHandler = replicationHandler();
    final RestoreStatusResponse response = instantiateJerseyResponse(RestoreStatusResponse.class);
    response.restoreStatus = new RestoreStatus();
    response.status = OK_STATUS;
    final Future<Boolean> future = replicationHandler.getRestoreFuture();
    if (future == null) {
      response.restoreStatus.status = RestoreState.NOT_STARTED;
      return response;
    }

    response.restoreStatus.snapshotName = replicationHandler.getCurrentRestoreName();
    if (future.isDone()) {
      try {
        response.restoreStatus.status = future.get() ? RestoreState.SUCCESS : RestoreState.FAILED;
      } catch (Exception e) {
        response.restoreStatus.status = RestoreState.FAILED;
        response.restoreStatus.exception = e.getMessage() != null ? e.getMessage() : e.toString();
      }
    } else {
      response.restoreStatus.status = RestoreState.IN_PROGRESS;
    }
    return response;
  }

  /** Parses the params of the v1 {@code command=restore} into a v2 request body. */
  public static ReplicationRestoreRequestBody createRestoreRequestBodyFromV1Params(
      SolrParams params) {
    final var requestBody = new ReplicationRestoreRequestBody();
    requestBody.name = params.get(NAME);
    requestBody.location = params.get(BACKUP_LOCATION);
    requestBody.repository = params.get(BACKUP_REPOSITORY);
    return requestBody;
  }

  /**
   * Runs the v1 {@code command=restore}, which reports a missing backup only through {@code
   * restorestatus} and responds with just the status.
   */
  public static void invokeRestoreWithV1Params(
      SolrCore core, ReplicationHandlerConfig config, SolrParams params, SolrQueryResponse rsp)
      throws IOException {
    new SnapshotBackupAPI(core, config)
        .doRestore(createRestoreRequestBodyFromV1Params(params), false);
    rsp.add(STATUS, OK_STATUS);
  }

  /** Runs the v1 {@code command=restorestatus}, which reports a failed restore as an error. */
  public static void invokeFetchRestoreStatusWithV1Params(
      SolrCore core, ReplicationHandlerConfig config, SolrQueryResponse rsp) {
    final RestoreStatusResponse restoreStatus =
        new SnapshotBackupAPI(core, config).fetchRestoreStatus();
    V2ApiUtils.squashIntoSolrResponseWithoutHeader(rsp, restoreStatus);
    if (restoreStatus.restoreStatus.exception != null) {
      rsp.getValues().remove(STATUS);
      rsp.add(STATUS, ERR_STATUS);
      rsp.add(MESSAGE, "Unable to read restorestatus");
      rsp.add(EXCEPTION, new Exception(restoreStatus.restoreStatus.exception));
    }
  }

  /** Runs the v1 {@code command=deletebackup}, which reports a missing backup as a 400. */
  public static void invokeDeleteBackupWithV1Params(
      SolrCore core, ReplicationHandlerConfig config, SolrParams params, SolrQueryResponse rsp) {
    final String name = params.required().get(NAME);
    try {
      new SnapshotBackupAPI(core, config)
          .doDeleteBackup(name, params.get(BACKUP_LOCATION), params.get(BACKUP_REPOSITORY));
    } catch (SolrException e) {
      if (e.code() == ErrorCode.NOT_FOUND.code) {
        throw new SolrException(ErrorCode.BAD_REQUEST, e.getMessage(), e);
      }
      throw e;
    }
    rsp.add(STATUS, OK_STATUS);
  }

  /**
   * Starts restoring the core's index from a backup in the background.
   *
   * @param requireExistingBackup if true, fail fast with a 404 when the named backup does not exist
   *     rather than reporting the failure through the restore status
   * @return the directory name of the backup being restored
   */
  private String doRestore(ReplicationRestoreRequestBody body, boolean requireExistingBackup)
      throws IOException {
    final ReplicationHandler replicationHandler = replicationHandler();
    if (replicationHandler.isRestoreInProgress()) {
      throw new SolrException(
          ErrorCode.BAD_REQUEST,
          "Restore in progress. Cannot run multiple restore operations" + "for the same core");
    }

    String location = body.location;
    String name = body.name;
    final CoreContainer cc = solrCore.getCoreContainer();
    final BackupRepository repo;
    if (body.repository != null) {
      repo = cc.newBackupRepository(body.repository);
      location = repo.getBackupLocation(location);
      if (location == null) {
        throw new IllegalArgumentException("location is required");
      }
    } else {
      repo = new LocalFileSystemRepository();
      // If location is not provided then assume that the restore index is present inside the data
      // directory.
      if (location == null) {
        location = solrCore.getDataDir();
      }
    }
    if ("file".equals(repo.createURI("x").getScheme())) {
      cc.assertPathAllowed(Path.of(location));
    }

    final URI locationUri = repo.createDirectoryURI(location);

    // If name is not provided then look for the last unnamed( the ones with the snapshot.timestamp
    // format) snapshot folder since we allow snapshots to be taken without providing a name. Pick
    // the latest timestamp.
    if (name == null) {
      String[] filePaths = repo.listAll(locationUri);
      List<OldBackupDirectory> dirs = new ArrayList<>();
      for (String f : filePaths) {
        OldBackupDirectory obd = new OldBackupDirectory(locationUri, f);
        if (obd.getTimestamp().isPresent()) {
          dirs.add(obd);
        }
      }
      Collections.sort(dirs);
      if (dirs.size() == 0) {
        throw new SolrException(
            ErrorCode.BAD_REQUEST,
            "No backup name specified and none found in " + solrCore.getDataDir());
      }
      name = dirs.get(0).getDirName();
    } else {
      // "snapshot." is prefixed by snapshooter
      name = "snapshot." + name;
      if (requireExistingBackup && !repo.exists(repo.resolveDirectory(locationUri, name))) {
        throw new SolrException(
            ErrorCode.NOT_FOUND,
            "Backup " + name + " cannot be found in directory: " + locationUri);
      }
    }

    replicationHandler.submitRestore(
        RestoreCore.create(repo, solrCore, locationUri, name), name, location);
    return name;
  }

  /**
   * Asynchronously deletes the named backup.
   *
   * @throws SolrException with {@link ErrorCode#NOT_FOUND} if the backup does not exist
   */
  @SuppressWarnings("deprecation")
  private void doDeleteBackup(String name, String location, String repoName) {
    final CoreContainer cc = solrCore.getCoreContainer();
    final BackupRepository repo;
    if (repoName != null) {
      repo = cc.newBackupRepository(repoName);
      location = repo.getBackupLocation(location);
      if (location == null) {
        throw new IllegalArgumentException("location is required");
      }
    } else {
      repo = new LocalFileSystemRepository();
      if (location == null) {
        location = solrCore.getDataDir();
      } else {
        location =
            solrCore.getCoreDescriptor().getInstanceDir().resolve(location).normalize().toString();
      }
    }
    if ("file".equals(repo.createURI("x").getScheme())) {
      cc.assertPathAllowed(Path.of(location));
    }

    final URI locationUri = repo.createDirectoryURI(location);
    final SnapShooter snapShooter = new SnapShooter(repo, solrCore, locationUri, name, null);
    snapShooter.validateDeleteSnapshot();
    snapShooter.deleteSnapAsync(replicationHandler());
  }

  private ReplicationHandler replicationHandler() {
    return (ReplicationHandler) solrCore.getRequestHandler(ReplicationHandler.PATH);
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
    final ReplicationHandler replicationHandler = replicationHandler();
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
