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

package org.apache.solr.handler.designer;

import static org.apache.solr.common.params.CommonParams.JSON_MIME;
import static org.apache.solr.common.params.CommonParams.VERSION_FIELD;
import static org.apache.solr.handler.admin.ConfigSetsHandler.DEFAULT_CONFIGSET_NAME;
import static org.apache.solr.schema.IndexSchema.NEST_PATH_FIELD_NAME;
import static org.apache.solr.schema.IndexSchema.ROOT_FIELD_NAME;
import static org.apache.solr.security.PermissionNameProvider.Name.CONFIG_EDIT_PERM;
import static org.apache.solr.security.PermissionNameProvider.Name.CONFIG_READ_PERM;

import jakarta.inject.Inject;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.Reader;
import java.lang.invoke.MethodHandles;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.apache.solr.api.JerseyResource;
import org.apache.solr.client.api.endpoint.SchemaDesignerApi;
import org.apache.solr.client.api.model.FlexibleSolrJerseyResponse;
import org.apache.solr.client.api.model.ListCollectionsResponse;
import org.apache.solr.client.api.model.SchemaDesignerAddRequestBody;
import org.apache.solr.client.api.model.SchemaDesignerAddResponse;
import org.apache.solr.client.api.model.SchemaDesignerAnalyzeResponse;
import org.apache.solr.client.api.model.SchemaDesignerConfigsResponse;
import org.apache.solr.client.api.model.SchemaDesignerFileContentsResponse;
import org.apache.solr.client.api.model.SchemaDesignerInfoResponse;
import org.apache.solr.client.api.model.SchemaDesignerPublishResponse;
import org.apache.solr.client.api.model.SchemaDesignerResponse;
import org.apache.solr.client.api.model.SchemaDesignerSchemaDiffResponse;
import org.apache.solr.client.api.model.SchemaDesignerSettingsResponse;
import org.apache.solr.client.api.model.SchemaDesignerUpdateRequestBody;
import org.apache.solr.client.api.model.SchemaDesignerUpdateResponse;
import org.apache.solr.client.api.model.SolrJerseyResponse;
import org.apache.solr.client.solrj.SolrServerException;
import org.apache.solr.client.solrj.impl.CloudSolrClient;
import org.apache.solr.client.solrj.request.CollectionAdminRequest;
import org.apache.solr.client.solrj.request.SolrQuery;
import org.apache.solr.client.solrj.response.QueryResponse;
import org.apache.solr.cloud.ZkConfigSetService;
import org.apache.solr.cloud.ZkSolrResourceLoader;
import org.apache.solr.common.SolrDocumentList;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.SolrInputDocument;
import org.apache.solr.common.SolrInputField;
import org.apache.solr.common.cloud.DocCollection;
import org.apache.solr.common.cloud.Slice;
import org.apache.solr.common.cloud.SolrZkClient;
import org.apache.solr.common.cloud.ZkMaintenanceUtils;
import org.apache.solr.common.cloud.ZkStateReader;
import org.apache.solr.common.util.SimpleOrderedMap;
import org.apache.solr.common.util.StrUtils;
import org.apache.solr.core.CoreContainer;
import org.apache.solr.core.SolrConfig;
import org.apache.solr.core.SolrResourceLoader;
import org.apache.solr.handler.designer.SchemaDesignerConfigSetHelper.SchemaObjectType;
import org.apache.solr.jersey.PermissionName;
import org.apache.solr.request.SolrQueryRequest;
import org.apache.solr.schema.IndexSchema;
import org.apache.solr.schema.ManagedIndexSchema;
import org.apache.solr.schema.SchemaField;
import org.apache.solr.util.ContentStream;
import org.apache.solr.util.RTimer;
import org.apache.zookeeper.KeeperException;
import org.noggit.JSONParser;
import org.noggit.ObjectBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** All V2 APIs have a prefix of /api/schema-designer/ */
public class SchemaDesigner extends JerseyResource
    implements SchemaDesignerApi, SchemaDesignerConstants {

  private static final Set<String> excludeConfigSetNames =
      Set.of(DEFAULT_CONFIGSET_NAME, MULTILINGUAL_CONFIGSET_NAME);

  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

  private final CoreContainer coreContainer;
  private final SchemaSuggester schemaSuggester;
  private final SampleDocumentsLoader sampleDocLoader;
  private final SchemaDesignerSettingsDAO settingsDAO;
  private final SchemaDesignerUpdateProcessors updateProcessors;
  private final SchemaDesignerConfigSetHelper configSetHelper;

  private final SolrQueryRequest solrQueryRequest;

  @Inject
  public SchemaDesigner(CoreContainer coreContainer, SolrQueryRequest solrQueryRequest) {
    this(
        coreContainer,
        SchemaDesigner.newSchemaSuggester(),
        SchemaDesigner.newSampleDocumentsLoader(),
        solrQueryRequest);
  }

  SchemaDesigner(
      CoreContainer coreContainer,
      SchemaSuggester schemaSuggester,
      SampleDocumentsLoader sampleDocLoader,
      SolrQueryRequest solrQueryRequest) {
    this.coreContainer = coreContainer;
    this.schemaSuggester = schemaSuggester;
    this.sampleDocLoader = sampleDocLoader;
    this.solrQueryRequest = solrQueryRequest;
    this.configSetHelper =
        new SchemaDesignerConfigSetHelper(this.coreContainer, this.schemaSuggester);
    this.settingsDAO = new SchemaDesignerSettingsDAO(coreContainer, configSetHelper);
    this.updateProcessors = new SchemaDesignerUpdateProcessors(configSetHelper);
  }

  public static SchemaSuggester newSchemaSuggester() {
    DefaultSchemaSuggester suggester = new DefaultSchemaSuggester();
    suggester.init(SimpleOrderedMap.of());
    return suggester;
  }

  public static SampleDocumentsLoader newSampleDocumentsLoader() {
    SampleDocumentsLoader loader = new DefaultSampleDocumentsLoader();
    loader.init(SimpleOrderedMap.of());
    return loader;
  }

  static String getConfigSetZkPath(final String configSet) {
    return getConfigSetZkPath(configSet, null);
  }

  static String getConfigSetZkPath(final String configSet, final String childNode) {
    String path = ZkConfigSetService.CONFIGS_ZKNODE + "/" + configSet;
    if (childNode != null) {
      path += "/" + childNode;
    }
    return path;
  }

  static String getMutableId(final String configSet) {
    return DESIGNER_PREFIX + configSet;
  }

  // Last-indexed schema version per temp collection, cached in ZK so it survives across
  // per-request SchemaDesigner instances.

  private Integer getIndexedVersion(String mutableId) throws IOException {
    String path = getConfigSetZkPath(mutableId, INDEXED_VERSION_ZNODE);
    try {
      byte[] data = zkStateReader().getZkClient().getData(path, null, null);
      return data != null && data.length > 0
          ? Integer.valueOf(new String(data, StandardCharsets.UTF_8))
          : null;
    } catch (KeeperException.NoNodeException nne) {
      return null;
    } catch (KeeperException | InterruptedException e) {
      throw new IOException(
          "Failed to read data from ZK at path: " + path, SolrZkClient.checkInterrupted(e));
    }
  }

  private void putIndexedVersion(String mutableId, int version) throws IOException {
    String path = getConfigSetZkPath(mutableId, INDEXED_VERSION_ZNODE);
    byte[] data = String.valueOf(version).getBytes(StandardCharsets.UTF_8);
    try {
      zkStateReader().getZkClient().makePath(path, data, false);
    } catch (KeeperException | InterruptedException e) {
      throw new IOException(
          "Failed to save data in ZK at path: " + path, SolrZkClient.checkInterrupted(e));
    }
  }

  private void removeIndexedVersion(String mutableId) throws IOException {
    String path = getConfigSetZkPath(mutableId, INDEXED_VERSION_ZNODE);
    try {
      zkStateReader().getZkClient().delete(path, -1);
    } catch (KeeperException.NoNodeException nne) {
      // already gone, nothing to do
    } catch (KeeperException | InterruptedException e) {
      throw new IOException(
          "Failed to delete data from ZK at path: " + path, SolrZkClient.checkInterrupted(e));
    }
  }

  @Override
  @PermissionName(CONFIG_READ_PERM)
  public SchemaDesignerInfoResponse getInfo(String configSet) throws Exception {
    requireNotEmpty(CONFIG_SET_PARAM, configSet);

    final var response = instantiateJerseyResponse(SchemaDesignerInfoResponse.class);
    response.configSet = configSet;
    boolean exists = configExists(configSet);
    response.published = exists;

    // mutable config may not exist yet as this is just an info check to gather some basic info the
    // UI needs
    String mutableId = getMutableId(configSet);

    // tricky: if there's a mutable config, prefer the settings from that first but fallback to the
    // original if not found
    SolrConfig srcConfig = exists ? configSetHelper.loadSolrConfig(configSet) : null;
    boolean mutableExists = configExists(mutableId);
    SolrConfig solrConfig = mutableExists ? configSetHelper.loadSolrConfig(mutableId) : srcConfig;
    SchemaDesignerSettings settings = settingsDAO.getSettings(solrConfig);
    addSettingsToResponse(settings, response);

    response.schemaVersion = configSetHelper.getCurrentSchemaVersion(mutableId);
    response.collections = exists ? configSetHelper.listCollectionsForConfig(configSet) : List.of();

    // don't fail if loading sample docs fails
    try {
      response.numDocs = configSetHelper.retrieveSampleDocs(configSet).size();
    } catch (Exception exc) {
      log.warn("Failed to load sample docs from blob store for {}", configSet, exc);
    }

    return response;
  }

  @Override
  @PermissionName(CONFIG_EDIT_PERM)
  public SchemaDesignerResponse prepNewSchema(String configSet, String copyFrom) throws Exception {
    requireNotEmpty(CONFIG_SET_PARAM, configSet);
    validateNewConfigSetName(configSet);

    final String effectiveCopyFrom = copyFrom != null ? copyFrom : DEFAULT_CONFIGSET_NAME;

    SchemaDesignerSettings settings =
        getMutableSchemaForConfigSet(configSet, -1, effectiveCopyFrom);
    ManagedIndexSchema schema = settings.getSchema();
    String mutableId = getMutableId(configSet);

    // make sure the temp collection for this analysis exists
    if (!zkStateReader().getClusterState().hasCollection(mutableId)) {
      removeIndexedVersion(mutableId);
      configSetHelper.createCollection(mutableId, mutableId);
    }

    settingsDAO.persistIfChanged(mutableId, settings);

    return buildSchemaDesignerResponse(
        SchemaDesignerResponse.class, configSet, schema, settings, null);
  }

  @Override
  @PermissionName(CONFIG_EDIT_PERM)
  public SolrJerseyResponse cleanupTempSchema(String configSet) throws Exception {
    requireNotEmpty(CONFIG_SET_PARAM, configSet);
    doCleanupTemp(configSet);
    return instantiateJerseyResponse(SolrJerseyResponse.class);
  }

  @Override
  @PermissionName(CONFIG_EDIT_PERM)
  public SchemaDesignerFileContentsResponse updateFileContents(
      String configSet, String file, InputStream fileContents) throws Exception {
    requireNotEmpty(CONFIG_SET_PARAM, configSet);
    requireNotEmpty("file", file);
    if (ConfigFilesDiff.FILES.contains(file)) {
      throw new SolrException(
          SolrException.ErrorCode.BAD_REQUEST,
          "'"
              + file
              + "' is maintained by the Schema Designer and Solr's Config API, so it can't be edited here.");
    }
    if (fileContents == null) {
      throw new SolrException(
          SolrException.ErrorCode.BAD_REQUEST, "Request body with file contents is required!");
    }

    String mutableId = getMutableId(configSet);
    String zkPath = getConfigSetZkPath(mutableId, file);
    if (!pathExistsInZk(zkPath)) {
      throw new SolrException(
          SolrException.ErrorCode.BAD_REQUEST,
          "File '" + file + "' not found in configSet: " + configSet);
    }

    byte[] data;
    try (InputStream in = fileContents) {
      data = in.readAllBytes();
    }
    if (SOLR_CONFIG_XML.equals(file)) {
      // verify the updated solrconfig.xml is valid before saving to ZK (to avoid things blowing up
      // later)
      try {
        InMemoryResourceLoader loader =
            new InMemoryResourceLoader(coreContainer, mutableId, SOLR_CONFIG_XML, data);
        SolrConfig.readFromResourceLoader(loader, SOLR_CONFIG_XML, null);
      } catch (Exception exc) {
        // haven't impacted the configSet yet, so just return the error directly
        return fileUpdateErrorResponse(SolrException.getRootCause(exc).getMessage(), data);
      }
    }

    // apply the update and reload the temp collection / re-index sample docs
    SolrZkClient zkClient = zkStateReader().getZkClient();
    byte[] previousData = setZkData(zkClient, zkPath, data);
    try {
      configSetHelper.reloadTempCollection(mutableId, false);
    } catch (Exception exc) {
      // other files (e.g. synonyms) are only checked when the collection loads them
      String cause = describeLoadFailure(mutableId, exc);
      setZkData(zkClient, zkPath, previousData);
      try {
        configSetHelper.reloadTempCollection(mutableId, false);
      } catch (Exception reloadExc) {
        log.error("Failed to reload {} after restoring {}", mutableId, file, reloadExc);
      }
      return fileUpdateErrorResponse(cause, data);
    }

    ManagedIndexSchema schema = loadLatestSchema(mutableId);
    Map<Object, Throwable> errorsDuringIndexing = null;
    SolrException solrExc = null;
    List<SolrInputDocument> docs = configSetHelper.retrieveSampleDocs(configSet);
    String[] analysisErrorHolder = new String[1];
    if (!docs.isEmpty()) {
      try {
        errorsDuringIndexing =
            indexSampleDocsWithRebuildOnAnalysisError(
                schema, docs, mutableId, true, analysisErrorHolder);
      } catch (SolrException exc) {
        solrExc = exc;
      }
    }

    SchemaDesignerFileContentsResponse response =
        buildSchemaDesignerResponse(
            SchemaDesignerFileContentsResponse.class, configSet, schema, null, docs);

    if (analysisErrorHolder[0] != null) {
      response.analysisError = analysisErrorHolder[0];
    }

    addErrorToResponse(
        mutableId,
        solrExc,
        errorsDuringIndexing,
        response,
        "Failed to re-index sample documents after update to the " + file + " file");

    return response;
  }

  @Override
  @PermissionName(CONFIG_READ_PERM)
  public FlexibleSolrJerseyResponse getSampleValue(
      String configSet, String fieldName, String idField, String docId) throws Exception {
    requireNotEmpty(CONFIG_SET_PARAM, configSet);
    requireNotEmpty(FIELD_PARAM, fieldName);
    requireNotEmpty(UNIQUE_KEY_FIELD_PARAM, idField);

    final List<SolrInputDocument> docs = configSetHelper.retrieveSampleDocs(configSet);
    String textValue = null;
    if (StrUtils.isNullOrEmpty(docId)) {
      // no doc ID from client ... find the first doc with a non-empty string value for fieldName
      Optional<SolrInputDocument> doc =
          docs.stream()
              .filter(
                  d ->
                      d.getField(fieldName) != null
                          && d.getField(fieldName).getFirstValue() != null
                          && !d.getField(fieldName).getFirstValue().toString().isEmpty())
              .findFirst();
      if (doc.isPresent()) {
        docId = doc.get().getFieldValue(idField).toString();
        textValue = doc.get().getField(fieldName).getFirstValue().toString();
      }
    } else {
      final String idFilter = docId;
      Optional<SolrInputDocument> doc =
          docs.stream()
              .filter(d -> idFilter.equals(String.valueOf(d.getFieldValue(idField))))
              .findFirst();
      if (doc.isPresent()) {
        SolrInputField field = doc.get().getField(fieldName);
        textValue =
            field != null && field.getFirstValue() != null ? field.getFirstValue().toString() : "";
      }
    }

    if (textValue != null) {
      var analysis = configSetHelper.analyzeField(configSet, fieldName, textValue);
      return buildFlexibleResponse(
          Map.of(idField, docId, fieldName, textValue, "analysis", analysis));
    }
    return instantiateJerseyResponse(FlexibleSolrJerseyResponse.class);
  }

  @Override
  @PermissionName(CONFIG_READ_PERM)
  public ListCollectionsResponse listCollectionsForConfig(String configSet) {
    requireNotEmpty(CONFIG_SET_PARAM, configSet);
    final var response = instantiateJerseyResponse(ListCollectionsResponse.class);
    response.collections = configSetHelper.listCollectionsForConfig(configSet);
    return response;
  }

  // CONFIG_EDIT_PERM is required here since this endpoint is used by the UI to determine if the
  // user has access to the Schema Designer UI
  @Override
  @PermissionName(CONFIG_EDIT_PERM)
  public SchemaDesignerConfigsResponse listDesignerConfigs() throws Exception {
    final var response = instantiateJerseyResponse(SchemaDesignerConfigsResponse.class);
    response.configSets = listEnabledConfigs();
    response.availableLanguages = configSetHelper.listAvailableLanguages();
    return response;
  }

  protected Map<String, Integer> listEnabledConfigs() throws IOException {
    List<String> configsInZk = configSetHelper.listConfigsInZk();
    final Map<String, Integer> configs =
        configsInZk.stream()
            .filter(c -> !excludeConfigSetNames.contains(c) && !c.startsWith(DESIGNER_PREFIX))
            .collect(Collectors.toMap(c -> c, c -> settingsDAO.isDesignerDisabled(c) ? 1 : 2));

    // add the in-progress but drop the _designer prefix
    configsInZk.stream()
        .filter(c -> c.startsWith(DESIGNER_PREFIX))
        .map(c -> c.substring(DESIGNER_PREFIX.length()))
        .forEach(c -> configs.putIfAbsent(c, 0));

    return configs;
  }

  @Override
  @PermissionName(CONFIG_EDIT_PERM)
  public SchemaDesignerAddResponse addSchemaObject(
      String configSet, Integer schemaVersion, SchemaDesignerAddRequestBody requestBody)
      throws Exception {
    requireNotEmpty(CONFIG_SET_PARAM, configSet);
    requireSchemaVersion(schemaVersion);
    final String mutableId = checkMutable(configSet, schemaVersion);

    String action;
    Map<String, Object> attrs;
    if (requestBody == null) {
      action = null;
      attrs = null;
    } else if (requestBody.addField != null) {
      action = "add-field";
      attrs = requestBody.addField;
    } else if (requestBody.addDynamicField != null) {
      action = "add-dynamic-field";
      attrs = requestBody.addDynamicField;
    } else if (requestBody.addCopyField != null) {
      action = "add-copy-field";
      attrs = requestBody.addCopyField;
    } else if (requestBody.addFieldType != null) {
      action = "add-field-type";
      attrs = requestBody.addFieldType;
    } else {
      action = null;
      attrs = null;
    }
    if (action == null) {
      throw new SolrException(
          SolrException.ErrorCode.BAD_REQUEST,
          "Request body must contain exactly one of: add-field, add-dynamic-field, add-copy-field, add-field-type");
    }

    Map<String, Object> addJson = Map.of(action, attrs);
    log.info("Adding new schema object from JSON: {}", addJson);

    String objectName = configSetHelper.addSchemaObject(configSet, addJson);

    ManagedIndexSchema schema = loadLatestSchema(mutableId);
    SchemaDesignerAddResponse response =
        buildSchemaDesignerResponse(
            SchemaDesignerAddResponse.class,
            configSet,
            schema,
            null,
            configSetHelper.retrieveSampleDocs(configSet));
    setSchemaObjectField(response, action, objectName);
    return response;
  }

  @Override
  @PermissionName(CONFIG_EDIT_PERM)
  public SchemaDesignerUpdateResponse updateSchemaObject(
      String configSet, Integer schemaVersion, SchemaDesignerUpdateRequestBody requestBody)
      throws Exception {
    requireNotEmpty(CONFIG_SET_PARAM, configSet);
    requireSchemaVersion(schemaVersion);
    final String mutableId = checkMutable(configSet, schemaVersion);

    if (requestBody == null || StrUtils.isNullOrEmpty(requestBody.name)) {
      throw new SolrException(
          SolrException.ErrorCode.BAD_REQUEST,
          "Invalid update request! JSON payload is missing the required name property: "
              + requestBody);
    }
    String name = requestBody.name;
    Map<String, Object> updateField = new HashMap<>(requestBody.getAdditionalProperties());
    updateField.put("name", name);
    log.info(
        "Updating schema object: configSet={}, mutableId={}, name={}, JSON={}",
        configSet,
        mutableId,
        name,
        updateField);

    SchemaDesignerSettings settings = getMutableSchemaForConfigSet(configSet, -1, null);
    ManagedIndexSchema schemaBeforeUpdate = settings.getSchema();

    Map<String, Object> updateResult =
        configSetHelper.updateSchemaObject(configSet, updateField, schemaBeforeUpdate);
    SolrException solrExc = (SolrException) updateResult.get("solrExc");
    String updateError = (String) updateResult.get(UPDATE_ERROR);
    String updateType = (String) updateResult.get("updateType");
    boolean needsRebuild = (boolean) updateResult.get("rebuild");

    // re-index the docs if no error to this point
    final ManagedIndexSchema schema = loadLatestSchema(mutableId);
    List<SolrInputDocument> docs = configSetHelper.retrieveSampleDocs(configSet);
    Map<Object, Throwable> errorsDuringIndexing = null;
    String[] analysisErrorHolder = new String[1];
    if (solrExc == null && !docs.isEmpty()) {
      try {
        errorsDuringIndexing =
            indexSampleDocsWithRebuildOnAnalysisError(
                schema, docs, mutableId, false, analysisErrorHolder);
      } catch (SolrException exc) {
        solrExc = exc;
        updateError =
            "Failed to re-index sample documents after update to the "
                + name
                + " "
                + updateType
                + " due to: "
                + solrExc.getMessage();
      }
    }

    SchemaDesignerUpdateResponse response =
        buildSchemaDesignerResponse(
            SchemaDesignerUpdateResponse.class, configSet, schema, settings, docs);
    response.updateType = updateType;
    if (FIELD_PARAM.equals(updateType)) {
      response.field = fieldToMap(schema.getField(name), schema);
    } else if ("type".equals(updateType)) {
      response.type = schema.getFieldTypeByName(name).getNamedPropertyValues(true);
    }

    if (analysisErrorHolder[0] != null) {
      response.analysisError = analysisErrorHolder[0];
    }

    addErrorToResponse(mutableId, solrExc, errorsDuringIndexing, response, updateError);

    response.rebuild = needsRebuild;
    return response;
  }

  @Override
  @PermissionName(CONFIG_EDIT_PERM)
  public SchemaDesignerResponse deleteField(
      String configSet, String fieldName, Integer schemaVersion) throws Exception {
    return deleteSchemaObject(configSet, schemaVersion, SchemaObjectType.FIELD, fieldName);
  }

  @Override
  @PermissionName(CONFIG_EDIT_PERM)
  public SchemaDesignerResponse deleteDynamicField(
      String configSet, String dynamicFieldName, Integer schemaVersion) throws Exception {
    return deleteSchemaObject(
        configSet, schemaVersion, SchemaObjectType.DYNAMIC_FIELD, dynamicFieldName);
  }

  @Override
  @PermissionName(CONFIG_EDIT_PERM)
  public SchemaDesignerResponse deleteFieldType(
      String configSet, String fieldTypeName, Integer schemaVersion) throws Exception {
    return deleteSchemaObject(configSet, schemaVersion, SchemaObjectType.FIELD_TYPE, fieldTypeName);
  }

  private SchemaDesignerResponse deleteSchemaObject(
      String configSet, Integer schemaVersion, SchemaObjectType objectType, String name)
      throws Exception {
    requireNotEmpty(CONFIG_SET_PARAM, configSet);
    requireSchemaVersion(schemaVersion);
    requireNotEmpty("name", name);
    final String mutableId = checkMutable(configSet, schemaVersion);

    SchemaDesignerSettings settings = getMutableSchemaForConfigSet(configSet, -1, null);
    ManagedIndexSchema schema = settings.getSchema();
    if (objectType == SchemaObjectType.FIELD) {
      if (name.equals(schema.getUniqueKeyField().getName())) {
        throw new SolrException(
            SolrException.ErrorCode.BAD_REQUEST,
            "Can't delete the uniqueKey field '" + name + "'; choose a different one first.");
      }
      if (VERSION_FIELD.equals(name)) {
        throw new SolrException(
            SolrException.ErrorCode.BAD_REQUEST, "Can't delete the '" + name + "' field.");
      }
      if (ROOT_FIELD_NAME.equals(name) || NEST_PATH_FIELD_NAME.equals(name)) {
        throw new SolrException(
            SolrException.ErrorCode.BAD_REQUEST,
            "Can't delete the '" + name + "' field; disable nested documents instead.");
      }
    }

    boolean exists =
        switch (objectType) {
          case FIELD -> schema.hasExplicitField(name);
          case DYNAMIC_FIELD -> SchemaDesignerConfigSetHelper.isDynamicFieldPattern(schema, name);
          case FIELD_TYPE -> schema.getFieldTypes().containsKey(name);
        };
    if (!exists) {
      throw new SolrException(
          SolrException.ErrorCode.NOT_FOUND,
          "No "
              + objectType.name().toLowerCase(Locale.ROOT).replace('_', ' ')
              + " named '"
              + name
              + "' in the "
              + configSet
              + " schema.");
    }

    configSetHelper.deleteSchemaObject(configSet, objectType, name, schema);

    // re-index the sample docs, which may add the field back if field guessing is enabled
    List<SolrInputDocument> docs = configSetHelper.retrieveSampleDocs(configSet);
    Map<Object, Throwable> errorsDuringIndexing = null;
    SolrException solrExc = null;
    String updateError = null;
    String[] analysisErrorHolder = new String[1];
    if (!docs.isEmpty()) {
      try {
        errorsDuringIndexing =
            indexSampleDocsWithRebuildOnAnalysisError(
                loadLatestSchema(mutableId), docs, mutableId, false, analysisErrorHolder);
      } catch (SolrException exc) {
        solrExc = exc;
        updateError =
            "Failed to re-index sample documents after deleting "
                + name
                + " due to: "
                + exc.getMessage();
      }
    }

    schema = loadLatestSchema(mutableId);
    SchemaDesignerResponse response =
        buildSchemaDesignerResponse(
            SchemaDesignerResponse.class, configSet, schema, settings, docs);
    if (analysisErrorHolder[0] != null) {
      response.analysisError = analysisErrorHolder[0];
    }
    addErrorToResponse(mutableId, solrExc, errorsDuringIndexing, response, updateError);
    return response;
  }

  @Override
  @PermissionName(CONFIG_EDIT_PERM)
  public SchemaDesignerPublishResponse publish(
      String configSet,
      Integer schemaVersion,
      String newCollection,
      Boolean reloadCollections,
      Integer numShards,
      Integer replicationFactor,
      Boolean indexToCollection,
      Boolean cleanupTempParam,
      Boolean disableDesigner)
      throws Exception {
    requireNotEmpty(CONFIG_SET_PARAM, configSet);
    requireSchemaVersion(schemaVersion);
    final String mutableId = checkMutable(configSet, schemaVersion);

    // @DefaultValue on the interface only fires through JAX-RS injection; direct Java callers
    // bypass it, so we resolve here to guard against NPE on unboxing below.
    final boolean doReloadCollections = Objects.requireNonNullElse(reloadCollections, false);
    final int shards = Objects.requireNonNullElse(numShards, 1);
    final int replicas = Objects.requireNonNullElse(replicationFactor, 1);
    final boolean doIndexToCollection = Objects.requireNonNullElse(indexToCollection, false);
    final boolean doCleanupTemp = Objects.requireNonNullElse(cleanupTempParam, true);
    final boolean doDisableDesigner = Objects.requireNonNullElse(disableDesigner, false);

    // verify the configSet we're going to apply changes to hasn't been changed since being loaded
    // for
    // editing by the schema designer
    SchemaDesignerSettings settings = settingsDAO.getSettings(mutableId);
    final Optional<Integer> publishedVersion = settings.getPublishedVersion();
    if (publishedVersion.isPresent()) {
      int currentVersionOfSrc = configSetHelper.getCurrentSchemaVersion(configSet);
      if (publishedVersion.get() != currentVersionOfSrc) {
        throw new SolrException(
            SolrException.ErrorCode.CONFLICT,
            "Version mismatch for "
                + configSet
                + "! Expected version "
                + publishedVersion.get()
                + " but current is "
                + currentVersionOfSrc
                + "; another user may have changed the published schema while you were making edits. "
                + "Publishing your changes would result in losing the edits from the other user.");
      }
    }

    if (StrUtils.isNotNullOrEmpty(newCollection)
        && zkStateReader().getClusterState().hasCollection(newCollection)) {
      throw new SolrException(
          SolrException.ErrorCode.BAD_REQUEST,
          "Collection '" + newCollection + "' already exists!");
    }

    if (configExists(configSet)) {
      SolrZkClient zkClient = coreContainer.getZkController().getZkClient();
      try {
        zkClient.zkTransfer(
            getConfigSetZkPath(mutableId), true, getConfigSetZkPath(configSet), true, true);
      } catch (KeeperException | InterruptedException e) {
        throw new IOException(
            "Failed to copy config set: " + mutableId, SolrZkClient.checkInterrupted(e));
      }
    } else {
      copyConfig(mutableId, configSet);
    }

    if (doReloadCollections) {
      log.debug("Reloading collections after update to configSet: {}", configSet);
      List<String> collectionsForConfig = configSetHelper.listCollectionsForConfig(configSet);
      CloudSolrClient csc = cloudClient();
      for (String next : collectionsForConfig) {
        CollectionAdminRequest.reloadCollection(next).processAsync(csc);
      }
    }

    // create new collection
    Map<Object, Throwable> errorsDuringIndexing = null;
    if (StrUtils.isNotNullOrEmpty(newCollection)) {
      configSetHelper.createCollection(newCollection, configSet, shards, replicas);
      if (doIndexToCollection) {
        List<SolrInputDocument> docs = configSetHelper.retrieveSampleDocs(configSet);
        if (!docs.isEmpty()) {
          ManagedIndexSchema schema = loadLatestSchema(mutableId);
          errorsDuringIndexing =
              indexSampleDocs(schema.getUniqueKeyField().getName(), docs, newCollection, true);
        }
      }
    }

    if (doCleanupTemp) {
      try {
        doCleanupTemp(configSet);
      } catch (IOException | SolrServerException | SolrException exc) {
        final String excStr = exc.toString();
        log.warn("Failed to clean-up temp collection {} due to: {}", mutableId, excStr);
      }
    }

    settings.setDisabled(doDisableDesigner);
    settingsDAO.persistIfChanged(configSet, settings);

    final var response = instantiateJerseyResponse(SchemaDesignerPublishResponse.class);
    response.configSet = configSet;
    response.schemaVersion = configSetHelper.getCurrentSchemaVersion(configSet);
    if (StrUtils.isNotNullOrEmpty(newCollection)) {
      response.newCollection = newCollection;
    }

    addErrorToResponse(newCollection, null, errorsDuringIndexing, response);

    return response;
  }

  @Override
  @PermissionName(CONFIG_EDIT_PERM)
  public SchemaDesignerAnalyzeResponse analyze(
      String configSet,
      Integer schemaVersion,
      String copyFrom,
      String uniqueKeyField,
      List<String> languages,
      Boolean enableDynamicFields,
      Boolean enableFieldGuessing,
      Boolean enableNestedDocs)
      throws Exception {
    final int schemaVersionInt = schemaVersion != null ? schemaVersion : -1;
    requireNotEmpty(CONFIG_SET_PARAM, configSet);

    // don't let the user edit the _default configSet with the designer (for now)
    if (excludeConfigSetNames.contains(configSet)) {
      throw new SolrException(
          SolrException.ErrorCode.BAD_REQUEST,
          "'" + configSet + "' is a reserved configSet name! Please choose a different name.");
    }
    validateNewConfigSetName(configSet);

    // Get the sample documents to analyze, preferring those in the request but falling back to
    // previously stored
    SampleDocuments sampleDocuments = loadSampleDocuments(configSet);

    // Get a mutable "temp" schema either from the specified copy source or configSet if it
    // already exists. Must stay unconditional, not just a fallback for copyFrom == null: below,
    // copyFrom is also relied on for syncing language files, and must match what the schema was
    // actually copied from.
    copyFrom =
        configExists(configSet)
            ? configSet
            : (copyFrom != null ? copyFrom : DEFAULT_CONFIGSET_NAME);

    String mutableId = getMutableId(configSet);

    // holds additional settings needed by the designer to maintain state
    SchemaDesignerSettings settings =
        getMutableSchemaForConfigSet(configSet, schemaVersionInt, copyFrom);
    ManagedIndexSchema schema = settings.getSchema();

    if (StrUtils.isNotNullOrEmpty(uniqueKeyField)) {
      String existingKeyField =
          schema.getUniqueKeyField() != null ? schema.getUniqueKeyField().getName() : null;
      if (!uniqueKeyField.equals(existingKeyField)) {
        // The Schema API doesn't support changing the ID field so would have to use XML directly
        throw new SolrException(
            SolrException.ErrorCode.BAD_REQUEST,
            "Changing the unique key field not supported yet!");
      }
    }

    boolean langsUpdated = false;
    List<String> langs;
    if (languages != null) {
      langs =
          languages.isEmpty() || (languages.size() == 1 && "*".equals(languages.getFirst()))
              ? List.of()
              : languages;
      if (!langs.equals(settings.getLanguages())) {
        settings.setLanguages(langs);
        langsUpdated = true;
      }
    } else {
      // nothing from client, go with what's stored in the settings ...
      langs = settings.getLanguages();
    }

    boolean dynamicUpdated = false;
    if (enableDynamicFields != null && enableDynamicFields != settings.dynamicFieldsEnabled()) {
      settings.setDynamicFieldsEnabled(enableDynamicFields);
      dynamicUpdated = true;
    }

    // language sync also adds and removes files, so those need to be part of the snapshot
    SchemaDesignerConfigSetHelper.ConfigSnapshot snapshot =
        configSetHelper.snapshotConfig(mutableId, schema.getResourceName(), langsUpdated);

    if (langsUpdated) {
      schema =
          configSetHelper.syncLanguageSpecificObjectsAndFiles(
              mutableId, schema, langs, settings.dynamicFieldsEnabled(), copyFrom);
    }

    if (dynamicUpdated) {
      if (!enableDynamicFields) {
        schema = configSetHelper.removeDynamicFields(schema);
      } else {
        schema = configSetHelper.restoreDynamicFields(mutableId, schema, langs, copyFrom);
      }
    }

    List<SolrInputDocument> docs = sampleDocuments.parsed;
    // documents with children can't be indexed without the nested docs fields
    if (docs.stream().anyMatch(SchemaDesigner::hasChildDocuments)) {
      enableNestedDocs = true;
    }
    if (enableNestedDocs != null && enableNestedDocs != settings.nestedDocsEnabled()) {
      settings.setNestedDocsEnabled(enableNestedDocs);
      schema =
          enableNestedDocs
              ? configSetHelper.enableNestedDocsFields(schema, false)
              : configSetHelper.deleteNestedDocsFieldsIfNeeded(schema, false);
    }

    if (!docs.isEmpty()) {
      if (sampleDocLoader.ensureUniqueKey(schema.getUniqueKeyField(), docs)) {
        configSetHelper.storeSampleDocs(configSet, docs);
      }
      Map<String, List<Object>> sampleValues = schemaSuggester.transposeDocs(docs);
      schema = analyzeInputDocs(sampleValues, schema, langs);
      // before the reload below, so it picks up the processors
      syncUpdateProcessors(mutableId, sampleValues, schema);
    }

    // persist the updated schema
    schema.persistManagedSchema(false);

    if (enableFieldGuessing != null && enableFieldGuessing != settings.fieldGuessingEnabled()) {
      settings.setFieldGuessingEnabled(enableFieldGuessing);
    }

    // make sure the temp collection for this analysis exists and can load the updated schema
    try {
      if (!zkStateReader().getClusterState().hasCollection(mutableId)) {
        configSetHelper.createCollection(mutableId, mutableId);
        removeIndexedVersion(mutableId);
      } else {
        configSetHelper.reloadTempCollection(mutableId, false);
      }
    } catch (Exception exc) {
      String cause = describeLoadFailure(mutableId, exc);
      rollback(snapshot);
      throw new SolrException(
          SolrException.ErrorCode.SERVER_ERROR,
          "Changes were not applied because the "
              + mutableId
              + " collection could not load the updated schema: "
              + cause,
          exc);
    }

    // index the sample docs using the suggested schema
    String[] analysisErrorHolder = new String[1];
    Map<Object, Throwable> errorsDuringIndexing = null;
    if (!docs.isEmpty()) {
      errorsDuringIndexing =
          indexSampleDocsWithRebuildOnAnalysisError(
              schema, docs, mutableId, false, analysisErrorHolder);
    }

    if (settingsDAO.persistIfChanged(mutableId, settings)) {
      configSetHelper.reloadTempCollection(mutableId, false);
    }

    SchemaDesignerAnalyzeResponse response =
        buildSchemaDesignerResponse(
            SchemaDesignerAnalyzeResponse.class,
            configSet,
            loadLatestSchema(mutableId),
            settings,
            docs);
    response.sampleSource = sampleDocuments.getSource();
    if (analysisErrorHolder[0] != null) {
      response.analysisError = analysisErrorHolder[0];
    }
    addErrorToResponse(mutableId, null, errorsDuringIndexing, response, null);
    return response;
  }

  private static boolean hasChildDocuments(SolrInputDocument doc) {
    return doc.hasChildDocuments()
        || doc.values().stream().anyMatch(f -> f.getFirstValue() instanceof SolrInputDocument);
  }

  /**
   * A reload failure only says the core couldn't reload, so try loading the schema here to find out
   * why.
   */
  private String describeLoadFailure(String mutableId, Exception loadFailure) {
    try {
      loadLatestSchema(mutableId);
    } catch (Exception exc) {
      return describeCauses(exc);
    }
    return describeCauses(loadFailure);
  }

  /**
   * The distinct messages along the cause chain, since the root cause alone can be meaningless,
   * e.g. a NullPointerException for a missing resource.
   */
  static String describeCauses(Throwable exc) {
    List<String> messages = new ArrayList<>();
    for (Throwable t = exc; t != null; t = t.getCause()) {
      String msg = t.getMessage() != null ? t.getMessage().strip() : "";
      if (!msg.isEmpty() && messages.stream().noneMatch(m -> m.contains(msg))) {
        messages.add(msg);
      }
    }
    return String.join("; ", messages);
  }

  private SchemaDesignerFileContentsResponse fileUpdateErrorResponse(
      String updateFileError, byte[] data) {
    final var errorResponse = instantiateJerseyResponse(SchemaDesignerFileContentsResponse.class);
    errorResponse.updateFileError = updateFileError;
    errorResponse.fileContent = new String(data, StandardCharsets.UTF_8);
    return errorResponse;
  }

  /** Sets the data of an existing znode, returning its previous data. */
  private static byte[] setZkData(SolrZkClient zkClient, String zkPath, byte[] data)
      throws IOException {
    try {
      byte[] previous = zkClient.getData(zkPath, null, null);
      zkClient.setData(zkPath, data);
      return previous;
    } catch (KeeperException | InterruptedException e) {
      throw new IOException(
          "Failed to save data in ZK at path: " + zkPath, SolrZkClient.checkInterrupted(e));
    }
  }

  private void rollback(SchemaDesignerConfigSetHelper.ConfigSnapshot snapshot) {
    String mutableId = snapshot.configSet();
    try {
      configSetHelper.restoreConfig(snapshot);
      if (zkStateReader().getClusterState().hasCollection(mutableId)) {
        configSetHelper.reloadTempCollection(mutableId, false);
      }
    } catch (Exception exc) {
      log.error("Failed to roll back changes to {}", mutableId, exc);
    }
  }

  @Override
  @PermissionName(CONFIG_READ_PERM)
  public FlexibleSolrJerseyResponse query(String configSet) throws Exception {
    requireNotEmpty(CONFIG_SET_PARAM, configSet);
    String mutableId = requireMutableConfigSet(configSet);

    if (!zkStateReader().getClusterState().hasCollection(mutableId)) {
      removeIndexedVersion(mutableId);
      configSetHelper.createCollection(mutableId, mutableId);
    }

    // only re-index if current state of test collection is not up-to-date
    int currentVersion = configSetHelper.getCurrentSchemaVersion(mutableId);
    Integer version = getIndexedVersion(mutableId);
    Map<Object, Throwable> errorsDuringIndexing = null;
    if (version == null || version != currentVersion) {
      log.debug(
          "Schema for collection {} is stale ({} != {}), need to re-index sample docs",
          mutableId,
          version,
          currentVersion);
      List<SolrInputDocument> docs = configSetHelper.retrieveSampleDocs(configSet);
      if (!docs.isEmpty()) {
        ManagedIndexSchema schema = loadLatestSchema(mutableId);
        errorsDuringIndexing =
            indexSampleDocsWithRebuildOnAnalysisError(schema, docs, mutableId, true, null);
        // the version changes when you index (due to field guessing URP)
        currentVersion = configSetHelper.getCurrentSchemaVersion(mutableId);
      }
      putIndexedVersion(mutableId, currentVersion);
    }

    if (errorsDuringIndexing != null) {
      // Re-indexing failed, so the temp collection may have partial or no data — running the query
      // would return misleading results. Return the indexing errors inline instead of proceeding.
      // FlexibleSolrJerseyResponse is used (rather than throwing) because the UI reads error fields
      // from the response body rather than relying on HTTP status codes.
      Map<String, Object> errorResponse = new HashMap<>();
      addErrorToResponse(
          mutableId,
          new SolrException(
              SolrException.ErrorCode.BAD_REQUEST,
              "Failed to re-index sample documents after schema updated."),
          errorsDuringIndexing,
          errorResponse,
          "Failed to re-index sample documents after schema updated.");
      return buildFlexibleResponse(errorResponse);
    }

    // execute the user's query against the temp collection
    QueryResponse qr = cloudClient().query(mutableId, solrQueryRequest.getParams());
    Map<String, Object> responseMap = new HashMap<>();
    qr.getResponse()
        .forEach(
            (name, val) -> {
              if ("response".equals(name) && val instanceof SolrDocumentList) {
                // SolrDocumentList extends ArrayList, so Jackson would serialize it as a plain
                // array, losing numFound/start metadata that the UI expects at data.response.docs
                SolrDocumentList docList = (SolrDocumentList) val;
                Map<String, Object> responseObj = new HashMap<>();
                responseObj.put("numFound", docList.getNumFound());
                responseObj.put("start", docList.getStart());
                responseObj.put("docs", new ArrayList<>(docList));
                responseMap.put(name, responseObj);
              } else {
                responseMap.put(name, val);
              }
            });
    return buildFlexibleResponse(responseMap);
  }

  /**
   * Return the diff of designer schema with the source schema (either previously published or the
   * copyFrom).
   */
  @Override
  @PermissionName(CONFIG_READ_PERM)
  public SchemaDesignerSchemaDiffResponse getSchemaDiff(String configSet) throws Exception {
    requireNotEmpty(CONFIG_SET_PARAM, configSet);

    SchemaDesignerSettings settings = getMutableSchemaForConfigSet(configSet, -1, null);
    // diff the published if found, else use the original source schema
    String sourceSchema = configExists(configSet) ? configSet : settings.getCopyFrom();
    final var response = instantiateJerseyResponse(SchemaDesignerSchemaDiffResponse.class);
    response.diff = ManagedSchemaDiff.diff(loadLatestSchema(sourceSchema), settings.getSchema());
    response.configDiff =
        ConfigFilesDiff.diff(
            coreContainer.getConfigSetService(), sourceSchema, getMutableId(configSet));
    response.diffSource = sourceSchema;
    addSettingsToResponse(settings, response);
    return response;
  }

  protected SampleDocuments loadSampleDocuments(String configSet) throws IOException {
    List<SolrInputDocument> docs = null;
    ContentStream stream = extractSingleContentStream(false);
    SampleDocuments sampleDocs = null;
    if (stream != null && stream.getContentType() != null) {
      sampleDocs =
          sampleDocLoader.parseDocsFromStream(
              solrQueryRequest.getParams(), stream, MAX_SAMPLE_DOCS);
      docs = sampleDocs.parsed;
      if (!docs.isEmpty()) {
        // user posted in some docs, if there are already docs stored in the blob store, then add
        // these to the existing set
        List<SolrInputDocument> stored = configSetHelper.retrieveSampleDocs(configSet);
        if (!stored.isEmpty()) {
          // keep the docs in the request as newest
          ManagedIndexSchema latestSchema = loadLatestSchema(getMutableId(configSet));
          docs =
              sampleDocs.appendDocs(
                  latestSchema.getUniqueKeyField().getName(), stored, MAX_SAMPLE_DOCS);
        }

        // store in the Filestore so that we always have access to these docs
        configSetHelper.storeSampleDocs(configSet, docs);
      }
    }

    if (docs == null || docs.isEmpty()) {
      // no sample docs in the request ... find in blob store (or fail if no docs previously stored)
      docs = configSetHelper.retrieveSampleDocs(configSet);

      // no docs? but if this schema has already been published, it's OK, we can skip the docs part
      if (docs.isEmpty() && !configExists(configSet)) {
        throw new SolrException(
            SolrException.ErrorCode.BAD_REQUEST,
            "No sample documents provided for analyzing schema! Only CSV/TSV, XML, JSON, and JSON lines supported.");
      }

      sampleDocs = new SampleDocuments(docs, "", "blob");
    }

    return sampleDocs;
  }

  protected ManagedIndexSchema analyzeInputDocs(
      final Map<String, List<Object>> docs, ManagedIndexSchema schema, List<String> langs) {
    // collect the fields to add ... adding all fields at once is faster than one-at-a-time
    List<SchemaField> fieldsToAdd = new ArrayList<>();
    for (String field : docs.keySet()) {
      List<Object> sampleValues = docs.getOrDefault(field, List.of());

      String normalizedField = normalizeFieldName(field);
      if (schema.hasExplicitField(normalizedField)) {
        SchemaField existing = schema.getField(normalizedField);
        schema = schemaSuggester.adaptExistingFieldToData(existing, sampleValues, schema);
        continue;
      }

      if (dynamicBase(normalizedField, schema) != null) {
        SchemaField dynamicMatch = schema.getField(normalizedField);
        if (dynamicMatch.multiValued() || !hasMultipleValues(sampleValues)) {
          continue;
        }
        // the dynamic field can't hold this field's values, so add it as a multi-valued field
        SimpleOrderedMap<Object> props = dynamicMatch.getNamedPropertyValues(false);
        props.remove("name");
        props.remove("type");
        props.put("multiValued", true);
        fieldsToAdd.add(
            schema.newField(normalizedField, dynamicMatch.getType().getTypeName(), props));
        continue;
      }

      Optional<SchemaField> maybeSchemaField =
          schemaSuggester.suggestField(normalizedField, sampleValues, schema, langs);
      maybeSchemaField.ifPresent(fieldsToAdd::add);
    }
    if (!fieldsToAdd.isEmpty()) {
      schema = (ManagedIndexSchema) schema.addFields(fieldsToAdd);
    }
    return schema;
  }

  /**
   * The pattern of the dynamic field that defines {@code name}, or null if there's none that's
   * useful to design with. A catch-all {@code *} dynamic field, or one that neither indexes nor
   * stores its values, doesn't count, so field guessing still adds explicit fields for what it
   * would match.
   */
  static String dynamicBase(String name, IndexSchema schema) {
    if (schema.getFields().containsKey(name)) {
      return null;
    }
    String pattern = schema.getDynamicPattern(name);
    if (pattern == null || "*".equals(pattern)) {
      return null;
    }
    SchemaField field = schema.getField(name);
    return field.indexed() || field.stored() || field.hasDocValues() ? pattern : null;
  }

  private static boolean hasMultipleValues(List<Object> sampleValues) {
    return sampleValues.stream().anyMatch(v -> v instanceof Collection);
  }

  /** Collapses all whitespace in a sample document's field name to a single underscore. */
  private static String normalizeFieldName(String field) {
    return field.trim().replaceAll("\\s+", "_");
  }

  /**
   * Lists the fields in the sample docs that only a dynamic field defines, with the pattern of that
   * dynamic field as {@code dynamicBase}.
   */
  List<Map<String, Object>> dynamicFieldMatches(
      List<SolrInputDocument> docs, ManagedIndexSchema schema) {
    if (docs == null || docs.isEmpty()) {
      return List.of();
    }
    return schemaSuggester.transposeDocs(docs).keySet().stream()
        .map(SchemaDesigner::normalizeFieldName)
        .distinct()
        .filter(name -> dynamicBase(name, schema) != null)
        .sorted()
        .<Map<String, Object>>map(name -> fieldToMap(schema.getField(name), schema))
        .toList();
  }

  SchemaDesignerSettings getMutableSchemaForConfigSet(
      final String configSet, final int schemaVersion, String copyFrom) throws IOException {
    // The designer works with mutable config sets stored in a "temp" znode in ZK instead of the
    // "live" configSet
    final String mutableId = getMutableId(configSet);

    ManagedIndexSchema schema;

    // create new from the built-in "_default" configSet
    int publishedVersion = -1;
    boolean isNew = false;
    if (!configExists(mutableId)) {

      // are they opening a temp of an existing?
      if (configExists(configSet)) {
        if (settingsDAO.isDesignerDisabled(configSet)) {
          throw new SolrException(
              SolrException.ErrorCode.BAD_REQUEST,
              "Schema '" + configSet + "' is locked for edits by the schema designer!");
        }
        publishedVersion = configSetHelper.getCurrentSchemaVersion(configSet);
        log.info(
            "Opening temp copy of {} as {} with publishedVersion {}",
            configSet,
            mutableId,
            publishedVersion);
        // ignore the copyFrom as we're making a mutable temp copy of an already published configSet
        copyConfig(configSet, mutableId);
        copyFrom = null;
      } else {
        copyConfig(copyFrom, mutableId);
      }
      isNew = true;
    }

    SolrConfig solrConfig = configSetHelper.loadSolrConfig(mutableId);
    try {
      schema = configSetHelper.loadLatestSchema(solrConfig);
    } catch (SolrException exc) {
      throw new SolrException(
          SolrException.ErrorCode.SERVER_ERROR,
          "Failed to load the schema of " + mutableId + ": " + describeCauses(exc),
          exc);
    }
    if (!isNew) {
      // schema is not new, so the provided version must match, otherwise, we're trying to edit
      // dirty data
      configSetHelper.checkSchemaVersion(mutableId, schemaVersion, schema.getSchemaZkVersion());
    }

    SchemaDesignerSettings settings =
        isNew && publishedVersion == -1
            ? settingsDAO.getNewDesignSettings(solrConfig)
            : settingsDAO.getSettings(solrConfig, schema);
    if (isNew) {
      if (DEFAULT_CONFIGSET_NAME.equals(copyFrom)
          && configSetHelper.ensureMultilingualConfigSet()) {
        schema =
            configSetHelper.restoreLanguageSpecificObjectsAndFiles(
                mutableId,
                schema,
                settings.getLanguages(),
                settings.dynamicFieldsEnabled(),
                MULTILINGUAL_CONFIGSET_NAME);
      }
      if (!configSet.equals(copyFrom)) {
        settings.setDisabled(false);
      }

      // remember where this new one came from
      if (copyFrom != null) {
        settings.setCopyFrom(copyFrom);
      }

      if (publishedVersion != -1) {
        // keep track of the version of the configSet the mutable is derived from in case another
        // user changes the derived from schema before we publish the mutable on top of it
        settings.setPublishedVersion(publishedVersion);
      }

      if (!settings.nestedDocsEnabled()) {
        schema = configSetHelper.deleteNestedDocsFieldsIfNeeded(schema, false);
      }

      if (!settings.dynamicFieldsEnabled()) {
        schema = configSetHelper.removeDynamicFields(schema);
      }

      schema.persistManagedSchema(false);
    }

    settings.setSchema(schema);

    return settings;
  }

  ManagedIndexSchema loadLatestSchema(String configSet) {
    return configSetHelper.loadLatestSchema(configSet);
  }

  protected ContentStream extractSingleContentStream(boolean required) {
    Iterable<ContentStream> streams = solrQueryRequest.getContentStreams();
    Iterator<ContentStream> iter = streams != null ? streams.iterator() : null;
    ContentStream stream = iter != null && iter.hasNext() ? iter.next() : null;
    if (required && stream == null)
      throw new SolrException(
          SolrException.ErrorCode.BAD_REQUEST, "No JSON content found in the request body!");

    return stream;
  }

  protected CloudSolrClient cloudClient() {
    return coreContainer.getZkController().getSolrClient();
  }

  protected ZkStateReader zkStateReader() {
    return coreContainer.getZkController().getZkStateReader();
  }

  /**
   * Indexes the sample docs into the temp collection, first installing the parse processors their
   * values need for {@code schema}, the collection's current schema.
   */
  protected Map<Object, Throwable> indexSampleDocsWithRebuildOnAnalysisError(
      ManagedIndexSchema schema,
      List<SolrInputDocument> docs,
      final String collectionName,
      boolean asBatch,
      String[] analysisErrorHolder)
      throws IOException, SolrServerException {
    if (syncUpdateProcessors(collectionName, schemaSuggester.transposeDocs(docs), schema)) {
      configSetHelper.reloadTempCollection(collectionName, false);
    }
    String idField = schema.getUniqueKeyField().getName();

    Map<Object, Throwable> results;
    try {
      results = indexSampleDocs(idField, docs, collectionName, asBatch);
    } catch (IllegalArgumentException analysisExc) {
      String errMsg = SolrException.getRootCause(analysisExc).getMessage();
      if (analysisErrorHolder != null) {
        analysisErrorHolder[0] = errMsg;
      }
      log.warn(
          "Rebuilding temp collection {} after low-level Lucene indexing issue: {}",
          collectionName,
          errMsg);
      configSetHelper.reloadTempCollection(collectionName, true);
      results = indexSampleDocs(idField, docs, collectionName, asBatch);
      log.info(
          "Re-index sample docs into {} after rebuild due to {} succeeded; results: {}",
          collectionName,
          errMsg,
          results);
    }
    return results;
  }

  /** Installs the parse processors that the sample values need for the schema. */
  private boolean syncUpdateProcessors(
      String mutableId, Map<String, List<Object>> sampleValues, ManagedIndexSchema schema)
      throws IOException {
    return updateProcessors.sync(
        mutableId, SchemaDesignerUpdateProcessors.needed(sampleValues, schema));
  }

  protected Map<Object, Throwable> indexSampleDocs(
      String idField, List<SolrInputDocument> docs, final String collectionName, boolean asBatch)
      throws IOException, SolrServerException {

    Map<Object, Throwable> errorsDuringIndexing = new LinkedHashMap<>();

    RTimer timer = new RTimer();

    // load sample docs from blob store
    CloudSolrClient cloudSolrClient = cloudClient();
    cloudSolrClient.deleteByQuery(collectionName, "*:*", 1);
    cloudSolrClient.optimize(collectionName, true, true, 1);

    final int commitWithin = 100;
    final int numDocs = docs.size();
    int numAdded = 0;
    if (asBatch) {
      cloudSolrClient.add(collectionName, docs, commitWithin);
      numAdded = docs.size();
    } else {
      int maxErrors = Math.min(100, Math.round(numDocs / 2f));
      for (SolrInputDocument next : docs) {
        try {
          cloudSolrClient.add(collectionName, next, commitWithin);
          ++numAdded;
        } catch (Exception exc) {
          Throwable rootCause = SolrException.getRootCause(exc);
          if (String.valueOf(rootCause.getMessage()).contains("possible analysis error")) {
            throw new IllegalArgumentException(rootCause);
          } else {
            Object docId = next.getFieldValue(idField);
            if (docId == null) {
              throw exc;
            }
            errorsDuringIndexing.put(docId, rootCause);

            // break if there are a lot of errors in indexing as something is very wrong if so ...
            if (errorsDuringIndexing.size() > 20 && errorsDuringIndexing.size() >= maxErrors) {
              break;
            }
          }
        }
      }
    }

    cloudSolrClient.commit(collectionName, true, true, true);

    if (!errorsDuringIndexing.isEmpty()) {
      return errorsDuringIndexing;
    }

    long numFound = waitToSeeSampleDocs(collectionName, numAdded);
    double tookMs = timer.getTime();
    log.debug("Indexed {} docs into collection {}, took {} ms", numFound, collectionName, tookMs);

    return !errorsDuringIndexing.isEmpty() ? errorsDuringIndexing : null;
  }

  protected long waitToSeeSampleDocs(String collectionName, long numAdded)
      throws IOException, SolrServerException {
    CloudSolrClient cloudSolrClient = cloudClient();
    SolrQuery query = new SolrQuery("*:*");
    query.setRows(0);
    QueryResponse queryResponse = cloudSolrClient.query(collectionName, query);
    long numFound = queryResponse.getResults().getNumFound();
    if (numFound < numAdded) {
      // wait up to 5 seconds for this to occur
      final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
      do {
        cloudSolrClient.commit(collectionName, true, true, true);
        queryResponse = cloudSolrClient.query(collectionName, query);
        numFound = queryResponse.getResults().getNumFound();
        if (numFound >= numAdded) {
          break;
        }
        try {
          Thread.sleep(200); // little pause to avoid flooding the server with requests in this loop
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          break;
        }
      } while (System.nanoTime() < deadline);

      if (numFound < numAdded) {
        throw new SolrException(
            SolrException.ErrorCode.SERVER_ERROR,
            "Failed to index " + numAdded + " sample docs into temp collection: " + collectionName);
      }
    }
    return numFound;
  }

  <T extends SchemaDesignerResponse> T buildSchemaDesignerResponse(
      Class<T> responseClass,
      String configSet,
      final ManagedIndexSchema schema,
      SchemaDesignerSettings settings,
      List<SolrInputDocument> docs)
      throws IOException {
    String mutableId = getMutableId(configSet);
    int currentVersion = configSetHelper.getCurrentSchemaVersion(mutableId);
    putIndexedVersion(mutableId, currentVersion);

    final T response = instantiateJerseyResponse(responseClass);

    DocCollection coll = zkStateReader().getCollection(mutableId);
    Collection<Slice> activeSlices = coll.getActiveSlices();
    if (!activeSlices.isEmpty()) {
      response.core = activeSlices.stream().findAny().orElseThrow().getLeader().getCoreName();
    }

    response.uniqueKeyField = schema.getUniqueKeyField().getName();
    response.configSet = configSet;
    // important: pass the designer the current schema zk version for MVCC
    response.schemaVersion = currentVersion;
    response.tempCollection = mutableId;
    response.collectionsForConfig = configSetHelper.listCollectionsForConfig(configSet);
    // Guess at a schema for each field found in the sample docs
    // Collect all fields across all docs with mapping to values
    response.fields =
        schema.getFields().values().stream()
            .map(f -> fieldToMap(f, schema))
            .sorted(Comparator.comparing(map -> ((String) map.get("name"))))
            .collect(Collectors.toList());

    response.dynamicFieldMatches = dynamicFieldMatches(docs, schema);

    if (settings == null) {
      settings = settingsDAO.getSettings(mutableId);
    }
    addSettingsToResponse(settings, response);

    response.dynamicFields =
        Arrays.stream(schema.getDynamicFieldPrototypes())
            .map(e -> e.getNamedPropertyValues(true))
            .sorted(Comparator.comparing(map -> ((String) map.get("name"))))
            .collect(Collectors.toList());

    response.fieldTypes =
        schema.getFieldTypes().values().stream()
            .map(fieldType -> fieldType.getNamedPropertyValues(true))
            .sorted(Comparator.comparing(map -> ((String) map.get("name"))))
            .collect(Collectors.toList());

    // files
    SolrZkClient zkClient = zkStateReader().getZkClient();
    String configPathInZk = getConfigSetZkPath(mutableId);
    final Set<String> files = new HashSet<>();
    try {
      ZkMaintenanceUtils.traverseZkTree(
          zkClient, configPathInZk, ZkMaintenanceUtils.VISIT_ORDER.VISIT_POST, files::add);
    } catch (KeeperException | InterruptedException e) {
      throw new IOException(
          "Failed to traverse files under: " + configPathInZk, SolrZkClient.checkInterrupted(e));
    }
    files.remove(configPathInZk);

    final String prefix = configPathInZk + "/";
    final int prefixLen = prefix.length();
    Set<String> stripPrefix =
        files.stream()
            .map(f -> f.startsWith(prefix) ? f.substring(prefixLen) : f)
            .collect(Collectors.toSet());
    stripPrefix.remove(schema.getResourceName());
    stripPrefix.remove("lang");
    stripPrefix.remove(INDEXED_VERSION_ZNODE); // treat this file as private

    List<String> sortedFiles = new ArrayList<>(stripPrefix);
    Collections.sort(sortedFiles);
    response.files = sortedFiles;
    response.readOnlyFiles = ConfigFilesDiff.FILES;

    // info about the sample docs
    if (docs != null) {
      final String uniqueKeyField = schema.getUniqueKeyField().getName();
      response.docIds =
          docs.stream()
              .map(d -> d.getFieldValue(uniqueKeyField))
              .filter(Objects::nonNull)
              .map(String::valueOf)
              .limit(100)
              .collect(Collectors.toList());
    }

    response.numDocs = docs != null ? docs.size() : -1;

    return response;
  }

  /**
   * Sets the response's name field for the schema object that was just added, based on the action
   * key from the Schema API request body. The four valid actions are pre-validated by {@link
   * SchemaDesignerConfigSetHelper#addSchemaObject}, so reaching {@code default} indicates a
   * programmer error (e.g. a new action added upstream without a corresponding case here).
   */
  private static void setSchemaObjectField(
      SchemaDesignerAddResponse response, String action, String value) {
    switch (action) {
      case "add-field" -> response.field = value;
      case "add-dynamic-field" -> response.dynamicField = value;
      case "add-field-type" -> response.fieldType = value;
      case "add-copy-field" -> {
        // Copy fields have no single "name" to surface on the response — the JS UI only checks
        // for an error and refreshes; nothing to set.
      }
      default ->
          throw new IllegalStateException(
              "Unhandled schema-designer action '"
                  + action
                  + "'; addSchemaObject should have rejected this upstream.");
    }
  }

  /**
   * Merges sample-document indexing errors into a response so the endpoint can return them to the
   * UI instead of throwing. Sample docs are indexed into a temp collection to drive field-type
   * inference; when that indexing fails, callers continue to build a normal response and use this
   * method to attach the error details.
   *
   * <p>Two error sources are accepted (either or both may be present):
   *
   * <ul>
   *   <li>{@code solrExc} — a top-level exception (e.g. the whole indexing call failed). May be
   *       {@code null}.
   *   <li>{@code errorsDuringIndexing} — per-document failures. Keys are the failing document's
   *       unique-id field VALUE (typed as {@code Object} because the schema's id field type is
   *       unknown — typically {@code String}, but could be e.g. {@code Long}); values are the root
   *       cause for that doc. May be {@code null} or empty.
   * </ul>
   *
   * <p>If both are absent, the response is left untouched. Otherwise, populates {@code updateError}
   * (message), {@code updateErrorCode} (HTTP-style code; defaults to 400), and {@code errorDetails}
   * (the per-doc map). The {@code updateError} parameter, when non-null, overrides {@code
   * solrExc.getMessage()} as the user-facing message.
   */
  protected void addErrorToResponse(
      String collection,
      SolrException solrExc,
      Map<Object, Throwable> errorsDuringIndexing,
      Map<String, Object> response,
      String updateError) {

    if (solrExc == null && (errorsDuringIndexing == null || errorsDuringIndexing.isEmpty())) {
      return; // no errors
    }

    if (updateError != null) {
      response.put(UPDATE_ERROR, updateError);
    }

    if (solrExc != null) {
      response.put("updateErrorCode", solrExc.code());
      response.putIfAbsent(UPDATE_ERROR, solrExc.getMessage());
    }

    response.putIfAbsent(UPDATE_ERROR, "Index sample documents into " + collection + " failed!");
    response.putIfAbsent("updateErrorCode", 400);
    if (errorsDuringIndexing != null) {
      response.put(ERROR_DETAILS, errorsDuringIndexing);
    }
  }

  /**
   * Overload that writes into the typed {@link SchemaDesignerResponse}. See {@link
   * #addErrorToResponse(String, SolrException, Map, Map, String)} for full semantics.
   */
  protected void addErrorToResponse(
      String collection,
      SolrException solrExc,
      Map<Object, Throwable> errorsDuringIndexing,
      SchemaDesignerResponse response,
      String updateError) {

    if (solrExc == null && (errorsDuringIndexing == null || errorsDuringIndexing.isEmpty())) {
      return; // no errors
    }

    if (updateError != null) {
      response.updateError = updateError;
    }

    if (solrExc != null) {
      response.updateErrorCode = solrExc.code();
      if (response.updateError == null) {
        response.updateError = solrExc.getMessage();
      }
    }

    if (response.updateError == null) {
      response.updateError = "Index sample documents into " + collection + " failed!";
    }
    if (response.updateErrorCode == null) {
      response.updateErrorCode = 400;
    }
    if (errorsDuringIndexing != null) {
      response.errorDetails = errorsDuringIndexing;
    }
  }

  /**
   * Overload that writes into the typed {@link SchemaDesignerPublishResponse}. See {@link
   * #addErrorToResponse(String, SolrException, Map, Map, String)} for full semantics. Note this
   * variant has no {@code updateError} override parameter — publish callers always derive the
   * message from {@code solrExc} or the default.
   */
  protected void addErrorToResponse(
      String collection,
      SolrException solrExc,
      Map<Object, Throwable> errorsDuringIndexing,
      SchemaDesignerPublishResponse response) {

    if (solrExc == null && (errorsDuringIndexing == null || errorsDuringIndexing.isEmpty())) {
      return; // no errors
    }

    if (solrExc != null) {
      response.updateErrorCode = solrExc.code();
      response.updateError = solrExc.getMessage();
    }

    if (response.updateError == null) {
      response.updateError = "Index sample documents into " + collection + " failed!";
    }
    if (response.updateErrorCode == null) {
      response.updateErrorCode = 400;
    }
    if (errorsDuringIndexing != null) {
      response.errorDetails = errorsDuringIndexing;
    }
  }

  protected SimpleOrderedMap<Object> fieldToMap(SchemaField f, ManagedIndexSchema schema) {
    SimpleOrderedMap<Object> map = f.getNamedPropertyValues(true);

    // add the copy field destination field names
    List<String> copyFieldNames =
        schema.getCopyFieldsList((String) map.get("name")).stream()
            .map(c -> c.getDestination().getName())
            .collect(Collectors.toList());
    map.add("copyDest", String.join(",", copyFieldNames));

    // a field that only a dynamic field defines carries that field's pattern
    String dynamicBase = dynamicBase(f.getName(), schema);
    if (dynamicBase != null) {
      map.add("dynamicBase", dynamicBase);
    }

    return map;
  }

  @SuppressWarnings("unchecked")
  protected Map<String, Object> readJsonFromRequest() throws IOException {
    ContentStream stream = extractSingleContentStream(true);
    String contentType = stream.getContentType();
    if (StrUtils.isNullOrEmpty(contentType)
        || !contentType.toLowerCase(Locale.ROOT).contains(JSON_MIME)) {
      throw new SolrException(SolrException.ErrorCode.BAD_REQUEST, "Expected JSON in request!");
    }
    final Object json;
    try (Reader reader = stream.getReader()) {
      json = ObjectBuilder.getVal(new JSONParser(reader));
    }
    return (Map<String, Object>) json;
  }

  void addSettingsToResponse(
      SchemaDesignerSettings settings, final SchemaDesignerSettingsResponse response) {
    response.languages = settings.getLanguages();
    response.enableFieldGuessing = settings.fieldGuessingEnabled();
    response.enableDynamicFields = settings.dynamicFieldsEnabled();
    response.enableNestedDocs = settings.nestedDocsEnabled();
    response.disabled = settings.isDisabled();
    settings.getPublishedVersion().ifPresent(v -> response.publishedVersion = v);
    response.copyFrom = settings.getCopyFrom();
  }

  /**
   * Returns the id of the configSet's mutable copy, or throws a 404 if the designer isn't editing
   * the configSet.
   */
  protected String requireMutableConfigSet(String configSet) throws IOException {
    String mutableId = getMutableId(configSet);
    if (!configExists(mutableId)) {
      throw new SolrException(
          SolrException.ErrorCode.NOT_FOUND,
          mutableId
              + " configSet not found! Are you sure "
              + configSet
              + " was being edited by the schema designer?");
    }
    return mutableId;
  }

  protected String checkMutable(String configSet, int clientSchemaVersion) throws IOException {
    // an apply just copies over the temp config to the "live" location
    String mutableId = requireMutableConfigSet(configSet);

    final int schemaVersionInZk = configSetHelper.getCurrentSchemaVersion(mutableId);
    if (schemaVersionInZk != -1) {
      // check the versions agree
      configSetHelper.checkSchemaVersion(mutableId, clientSchemaVersion, schemaVersionInZk);
    } // else the stored is -1, can't really enforce here

    return mutableId;
  }

  protected void requireSchemaVersion(Integer schemaVersion) {
    ensureRequiredParameterProvided(SCHEMA_VERSION_PARAM, schemaVersion);
    if (schemaVersion < 0) {
      throw new SolrException(
          SolrException.ErrorCode.BAD_REQUEST, SCHEMA_VERSION_PARAM + " is a required parameter!");
    }
  }

  protected void requireNotEmpty(final String param, final String value) {
    ensureRequiredParameterProvided(param, value);
    if (value.isEmpty()) {
      throw new SolrException(
          SolrException.ErrorCode.BAD_REQUEST, param + " is a required parameter!");
    }
  }

  protected void doCleanupTemp(String configSet) throws IOException, SolrServerException {
    String mutableId = getMutableId(configSet);
    CollectionAdminRequest.deleteCollection(mutableId).process(cloudClient());
    configSetHelper.deleteStoredSampleDocs(configSet);
    deleteConfig(mutableId);
  }

  protected FlexibleSolrJerseyResponse buildFlexibleResponse(Map<String, Object> responseMap) {
    final var response = instantiateJerseyResponse(FlexibleSolrJerseyResponse.class);
    responseMap.forEach(response::setUnknownProperty);
    return response;
  }

  private boolean configExists(String configSet) throws IOException {
    return coreContainer.getConfigSetService().checkConfigExists(configSet);
  }

  private void deleteConfig(String configSet) throws IOException {
    coreContainer.getConfigSetService().deleteConfig(configSet);
  }

  private void copyConfig(String from, String to) throws IOException {
    coreContainer.getConfigSetService().copyConfig(from, to);
  }

  private void validateNewConfigSetName(String configSet) {
    if (configSet.length() > 50) {
      throw new SolrException(
          SolrException.ErrorCode.BAD_REQUEST, "Schema name should be 50 characters or less");
    }
    if (configSet.contains(" ") || configSet.contains("/")) {
      throw new SolrException(
          SolrException.ErrorCode.BAD_REQUEST,
          "Schema name should not contain spaces or forward slash");
    }
  }

  private boolean pathExistsInZk(final String zkPath) throws IOException {
    SolrZkClient zkClient = zkStateReader().getZkClient();
    try {
      return zkClient.exists(zkPath);
    } catch (KeeperException | InterruptedException e) {
      throw new IOException(
          "Failed to check if path exists: " + zkPath, SolrZkClient.checkInterrupted(e));
    }
  }

  private static class InMemoryResourceLoader extends SolrResourceLoader {
    String resource;
    byte[] data;
    ZkSolrResourceLoader delegate;

    public InMemoryResourceLoader(
        CoreContainer cc, String configSet, String resource, byte[] data) {
      super(cc.getResourceLoader().getInstancePath(), cc.getResourceLoader().getClassLoader());

      final SolrResourceLoader resourceLoader = cc.getResourceLoader();
      this.delegate =
          new ZkSolrResourceLoader(
              resourceLoader.getInstancePath(),
              configSet,
              resourceLoader.getClassLoader(),
              cc.getZkController());
      this.resource = resource;
      this.data = data;
    }

    @Override
    public InputStream openResource(String res) throws IOException {
      return (this.resource.equals(res))
          ? new ByteArrayInputStream(data)
          : delegate.openResource(res);
    }
  }
}
