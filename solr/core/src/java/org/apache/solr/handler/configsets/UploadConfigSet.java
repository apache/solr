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
package org.apache.solr.handler.configsets;

import static org.apache.solr.security.PermissionNameProvider.Name.CONFIG_EDIT_PERM;

import jakarta.inject.Inject;
import java.io.IOException;
import java.io.InputStream;
import java.lang.invoke.MethodHandles;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Enumeration;
import java.util.List;
import java.util.zip.ZipEntry;
import java.util.zip.ZipException;
import java.util.zip.ZipFile;
import org.apache.solr.client.api.endpoint.ConfigsetsApi;
import org.apache.solr.client.api.model.SolrJerseyResponse;
import org.apache.solr.client.solrj.util.SolrIdentifierValidator;
import org.apache.solr.common.SolrException;
import org.apache.solr.core.ConfigSetService;
import org.apache.solr.core.CoreContainer;
import org.apache.solr.jersey.PermissionName;
import org.apache.solr.request.SolrQueryRequest;
import org.apache.solr.response.SolrQueryResponse;
import org.apache.solr.util.FileTypeMagicUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * V2 API implementation for uploading a configset as a zip file.
 *
 * <p>This API (GET /v2/configsets) is analogous to the v1 /admin/configs?action=UPLOAD command.
 */
public class UploadConfigSet extends ConfigSetAPIBase
    implements ConfigsetsApi.Upload, ConfigsetsApi.PutFile {

  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

  @Inject
  public UploadConfigSet(
      CoreContainer coreContainer,
      SolrQueryRequest solrQueryRequest,
      SolrQueryResponse solrQueryResponse) {
    super(coreContainer, solrQueryRequest, solrQueryResponse);
  }

  @Override
  @PermissionName(CONFIG_EDIT_PERM)
  public SolrJerseyResponse uploadConfigSet(
      String configSetName, Boolean overwrite, Boolean cleanup, InputStream requestBody)
      throws IOException {
    final var response = instantiateJerseyResponse(SolrJerseyResponse.class);
    ensureConfigSetUploadEnabled();
    SolrIdentifierValidator.validateConfigSetName(configSetName);

    boolean overwritesExisting = configSetService.checkConfigExists(configSetName);
    // Get upload parameters
    if (overwrite == null) overwrite = true;
    if (cleanup == null) cleanup = false;

    if (overwritesExisting && !overwrite) {
      throw new SolrException(
          SolrException.ErrorCode.BAD_REQUEST,
          "The configuration " + configSetName + " already exists");
    }

    List<String> filesToDelete;
    if (overwritesExisting && cleanup) {
      filesToDelete = configSetService.getAllConfigFiles(configSetName);
    } else {
      filesToDelete = new ArrayList<>();
    }

    // Write the request body to a temp file so we can use ZipFile, which reads the central
    // directory and correctly handles entries that use the STORED method with an EXT (data
    // descriptor) flag — a combination that ZipInputStream cannot process.  This allows
    // zero-byte files (e.g. created with `touch`) to be included in the uploaded configset.
    final Path tempZip = Files.createTempFile("solr-configset-upload-", ".zip");
    try {
      Files.copy(requestBody, tempZip, StandardCopyOption.REPLACE_EXISTING);
      try (ZipFile zipFile = new ZipFile(tempZip.toFile())) {
        // First pass: validate every entry path before any of them is read or written,
        // so an archive containing an unsafe path fails as a whole instead of leaving a
        // partially uploaded configset behind. This pass retains no entry bytes, so heap
        // use stays proportional to the largest single file rather than the total
        // uncompressed size of the archive.
        boolean hasEntry = false;
        Enumeration<? extends ZipEntry> entries = zipFile.entries();
        while (entries.hasMoreElements()) {
          ZipEntry zipEntry = entries.nextElement();
          hasEntry = true;
          // Backslashes are invalid as ZIP separators, but older Windows-produced archives may
          // contain them. Normalize before handing the path to either config-set implementation.
          String filePath = normalizeZipEntryName(zipEntry.getName());
          if (zipEntry.isDirectory() && filePath.equals("/")) {
            // Archives exported by older Solr versions can contain a directory entry
            // for the archive root itself, named "/". It carries no file, so ignore it
            // instead of rejecting the whole archive; any other absolute path fails
            // the check below.
          } else if (!isSafeZipEntryPath(filePath)) {
            // Neither backend may ever see an unsafe entry path: the filesystem backend
            // would resolve it outside of the configset directory, and the ZooKeeper
            // backend cannot use it as a znode path segment at all.
            throw new SolrException(
                SolrException.ErrorCode.BAD_REQUEST,
                "The zip entry path '"
                    + filePath
                    + "' is not valid: entry paths must not be empty, absolute,"
                    + " drive-qualified, or contain '.' or '..' segments.");
          }
          if (!filesToDelete.isEmpty()) {
            filesToDelete.remove(filePath);
            // Zip files need not have entries for directories. Keep the parents of every entry,
            // because deleting a directory also deletes the files in it.
            for (int slash = filePath.lastIndexOf('/');
                slash > 0;
                slash = filePath.lastIndexOf('/', slash - 1)) {
              filesToDelete.remove(filePath.substring(0, slash + 1));
            }
          }
        }
        if (!hasEntry) {
          throw new SolrException(
              SolrException.ErrorCode.BAD_REQUEST,
              "Either empty zipped data, or non-zipped data was uploaded. In order to upload a configSet, you must zip a non-empty directory to upload.");
        }
        // Second pass: every path is known to be safe now, so read and dispatch one
        // entry at a time.
        entries = zipFile.entries();
        while (entries.hasMoreElements()) {
          ZipEntry zipEntry = entries.nextElement();
          String filePath = normalizeZipEntryName(zipEntry.getName());
          if (!zipEntry.isDirectory() && !filePath.endsWith("/")) {
            try (InputStream entryStream = zipFile.getInputStream(zipEntry)) {
              configSetService.uploadFileToConfig(
                  configSetName, filePath, entryStream.readAllBytes(), true);
            }
          }
        }
      } catch (ZipException e) {
        throw new SolrException(
            SolrException.ErrorCode.BAD_REQUEST,
            "Failed to read the uploaded zip file: " + e.getMessage(),
            e);
      }
    } finally {
      Files.deleteIfExists(tempZip);
    }
    deleteUnusedFiles(configSetService, configSetName, filesToDelete);

    return response;
  }

  static String normalizeZipEntryName(String entryName) {
    return entryName.replace('\\', '/');
  }

  /**
   * Whether a normalized zip entry path stays inside the configset it is uploaded to. Absolute
   * paths, drive-qualified Windows paths, empty names, and paths with "." or ".." segments are
   * unsafe: the filesystem backend would resolve them outside of the configset directory, and the
   * ZooKeeper backend cannot use them as znode path segments at all.
   */
  static boolean isSafeZipEntryPath(String normalizedPath) {
    if (normalizedPath.isEmpty() || normalizedPath.startsWith("/")) {
      return false;
    }
    // A drive-qualified name such as "C:/..." does not start with "/" but is still
    // absolute on Windows. The check must not depend on the host platform, and a colon
    // cannot appear in a Windows file name at all, so reject any leading drive
    // designator here.
    if (normalizedPath.length() >= 2
        && Character.isLetter(normalizedPath.charAt(0))
        && normalizedPath.charAt(1) == ':') {
      return false;
    }
    for (String segment : normalizedPath.split("/")) {
      if (segment.equals(".") || segment.equals("..")) {
        return false;
      }
    }
    return true;
  }

  @Override
  @PermissionName(CONFIG_EDIT_PERM)
  public SolrJerseyResponse uploadConfigSetFile(
      String configSetName, String filePath, InputStream requestBody) throws IOException {
    final var response = instantiateJerseyResponse(SolrJerseyResponse.class);
    ensureConfigSetUploadEnabled();
    SolrIdentifierValidator.validateConfigSetName(configSetName);

    boolean overwrite = true;

    // Get upload parameters

    String singleFilePath = filePath != null ? filePath : "";

    String fixedSingleFilePath = singleFilePath;
    if (!fixedSingleFilePath.isEmpty() && fixedSingleFilePath.charAt(0) == '/') {
      fixedSingleFilePath = fixedSingleFilePath.substring(1);
    }
    // Validate before reading the body so an invalid path fails without allocating the payload.
    fixedSingleFilePath = normalizeZipEntryName(fixedSingleFilePath);
    if (fixedSingleFilePath.isEmpty() || !isSafeZipEntryPath(fixedSingleFilePath)) {
      throw new SolrException(
          SolrException.ErrorCode.BAD_REQUEST,
          "The file path provided for upload, '" + singleFilePath + "', is not valid.");
    }
    byte[] data = requestBody.readAllBytes();
    if (ConfigSetService.isFileForbiddenInConfigSets(fixedSingleFilePath)
        || FileTypeMagicUtil.isFileForbiddenInConfigset(data)) {
      throw new SolrException(
          SolrException.ErrorCode.BAD_REQUEST,
          "The file type provided for upload, '"
              + singleFilePath
              + "', is forbidden for use in configSets.");
    }
    // Create a node for the configuration in config
    // For creating the baseNode, the cleanup parameter is only allowed to be true when
    // singleFilePath is not passed.
    configSetService.uploadFileToConfig(configSetName, fixedSingleFilePath, data, overwrite);
    return response;
  }

  private void deleteUnusedFiles(
      ConfigSetService configSetService, String configName, List<String> filesToDelete)
      throws IOException {
    if (!filesToDelete.isEmpty()) {
      if (log.isInfoEnabled()) {
        log.info("Cleaning up {} unused files", filesToDelete.size());
      }
      if (log.isDebugEnabled()) {
        log.debug("Cleaning up unused files: {}", filesToDelete);
      }
      configSetService.deleteFilesFromConfig(configName, filesToDelete);
    }
  }
}
