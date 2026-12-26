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

import static org.apache.solr.common.params.CommonParams.VERSION_FIELD;
import static org.apache.solr.common.util.Utils.toJavabin;
import static org.apache.solr.handler.admin.ConfigSetsHandler.DEFAULT_CONFIGSET_NAME;
import static org.apache.solr.handler.designer.SchemaDesigner.getConfigSetZkPath;
import static org.apache.solr.handler.designer.SchemaDesigner.getMutableId;
import static org.apache.solr.schema.IndexSchema.NEST_PATH_FIELD_NAME;
import static org.apache.solr.schema.IndexSchema.ROOT_FIELD_NAME;
import static org.apache.solr.schema.ManagedIndexSchemaFactory.DEFAULT_MANAGED_SCHEMA_RESOURCE_NAME;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.lang.invoke.MethodHandles;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import org.apache.lucene.util.IOSupplier;
import org.apache.solr.client.api.model.AddCopyFieldOperation;
import org.apache.solr.client.api.model.SchemaDesignerConfigsResponse.Language;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.client.solrj.SolrResponse;
import org.apache.solr.client.solrj.SolrServerException;
import org.apache.solr.client.solrj.impl.CloudSolrClient;
import org.apache.solr.client.solrj.request.CollectionAdminRequest;
import org.apache.solr.client.solrj.request.GenericSolrRequest;
import org.apache.solr.client.solrj.request.schema.FieldTypeDefinition;
import org.apache.solr.client.solrj.request.schema.SchemaRequest;
import org.apache.solr.client.solrj.response.json.JsonMapResponseParser;
import org.apache.solr.client.solrj.response.schema.SchemaResponse;
import org.apache.solr.cloud.ZkConfigSetService;
import org.apache.solr.cloud.ZkSolrResourceLoader;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.SolrException.ErrorCode;
import org.apache.solr.common.SolrInputDocument;
import org.apache.solr.common.cloud.DocCollection;
import org.apache.solr.common.cloud.SolrZkClient;
import org.apache.solr.common.cloud.ZkMaintenanceUtils;
import org.apache.solr.common.cloud.ZkStateReader;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.common.util.CommandOperation;
import org.apache.solr.common.util.EnvUtils;
import org.apache.solr.common.util.SimpleOrderedMap;
import org.apache.solr.common.util.Utils;
import org.apache.solr.core.ConfigSetService;
import org.apache.solr.core.CoreContainer;
import org.apache.solr.core.SolrConfig;
import org.apache.solr.core.SolrResourceLoader;
import org.apache.solr.filestore.ClusterFileStore;
import org.apache.solr.filestore.FileStore;
import org.apache.solr.filestore.FileStoreAPI;
import org.apache.solr.handler.admin.CollectionsHandler;
import org.apache.solr.schema.FieldType;
import org.apache.solr.schema.IndexSchema;
import org.apache.solr.schema.ManagedIndexSchema;
import org.apache.solr.schema.ManagedIndexSchemaFactory;
import org.apache.solr.schema.SchemaField;
import org.apache.solr.schema.SchemaManagerUtils;
import org.apache.solr.schema.SchemaMetadata;
import org.apache.solr.schema.TextField;
import org.apache.solr.servlet.CoreContainerProvider;
import org.apache.solr.util.RTimer;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.data.Stat;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

class SchemaDesignerConfigSetHelper implements SchemaDesignerConstants {

  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

  /** The kinds of schema object the designer can delete. */
  enum SchemaObjectType {
    FIELD,
    DYNAMIC_FIELD,
    FIELD_TYPE
  }

  private static final Set<String> removeFieldProps =
      new HashSet<>(Arrays.asList("href", "id", "copyDest", "dynamicBase"));
  private static final List<String> includeLangIds = Arrays.asList("ws", "general", "rev", "sort");
  private static final String ZNODE_PATH_DELIM = "/";
  private static final String MULTIVALUED = "multiValued";
  private static final int TEXT_PREFIX_LEN = "text_".length();

  private final CoreContainer cc;
  private final SchemaSuggester schemaSuggester;

  SchemaDesignerConfigSetHelper(CoreContainer cc, SchemaSuggester schemaSuggester) {
    this.cc = cc;
    this.schemaSuggester = schemaSuggester;
  }

  @SuppressWarnings("unchecked")
  Map<String, Object> analyzeField(String configSet, String fieldName, String fieldText)
      throws IOException {
    final String mutableId = getMutableId(configSet);
    var solrParams = new ModifiableSolrParams();
    solrParams.set("analysis.showmatch", true);
    solrParams.set("analysis.fieldname", fieldName);
    solrParams.set("analysis.fieldvalue", "POST");
    var request =
        new GenericSolrRequest(
                SolrRequest.METHOD.POST,
                "/analysis/field",
                SolrRequest.SolrRequestType.ADMIN,
                solrParams)
            .setRequiresCollection(true);
    request.withContent(fieldText.getBytes(StandardCharsets.UTF_8), "text/plain");
    request.setResponseParser(new JsonMapResponseParser());
    try {
      var resp = request.process(cloudClient(), mutableId).getResponse();
      return (Map<String, Object>) resp.get("analysis");
    } catch (SolrServerException e) {
      throw new SolrException(ErrorCode.SERVER_ERROR, e);
    }
  }

  List<String> listCollectionsForConfig(String configSet) {
    return zkStateReader()
        .getClusterState()
        .collectionStream()
        .filter(c -> configSet.equals(c.getConfigName()))
        .map(DocCollection::getName)
        .toList();
  }

  @SuppressWarnings("unchecked")
  public String addSchemaObject(String configSet, Map<String, Object> addJson)
      throws IOException, SolrServerException {
    String mutableId = getMutableId(configSet);
    SchemaRequest.Update addAction;
    String action;
    String objectName = null;
    if (addJson.containsKey("add-field")) {
      action = "add-field";
      Map<String, Object> fieldAttrs = (Map<String, Object>) addJson.get(action);
      objectName = (String) fieldAttrs.get("name");
      addAction = new SchemaRequest.AddField(fieldAttrs);
    } else if (addJson.containsKey("add-dynamic-field")) {
      action = "add-dynamic-field";
      Map<String, Object> fieldAttrs = (Map<String, Object>) addJson.get(action);
      objectName = (String) fieldAttrs.get("name");
      addAction = new SchemaRequest.AddDynamicField(fieldAttrs);
    } else if (addJson.containsKey("add-copy-field")) {
      action = "add-copy-field";
      AddCopyFieldOperation copyField =
          (AddCopyFieldOperation)
              SchemaManagerUtils.convertToSchemaChangeOperations(
                  new CommandOperation(action, addJson.get(action)));
      String unknownProperties = SchemaManagerUtils.describeUnknownProperties(copyField);
      if (unknownProperties != null) {
        throw new SolrException(SolrException.ErrorCode.BAD_REQUEST, unknownProperties);
      }
      addAction =
          new SchemaRequest.AddCopyField(
              copyField.source, copyField.destinations, copyField.maxChars);
    } else if (addJson.containsKey("add-field-type")) {
      action = "add-field-type";
      Map<String, Object> fieldAttrs = (Map<String, Object>) addJson.get(action);
      objectName = (String) fieldAttrs.get("name");
      FieldTypeDefinition ftDef = new FieldTypeDefinition();
      ftDef.setAttributes(fieldAttrs);
      addAction = new SchemaRequest.AddFieldType(ftDef);
    } else {
      throw new SolrException(
          SolrException.ErrorCode.BAD_REQUEST, "Unsupported action in request body! " + addJson);
    }

    // Using the SchemaAPI vs. working on the schema directly because SchemaField.create methods are
    // package protected
    log.info("Sending {} request for configSet {}: {}", action, mutableId, addJson);
    processSchemaUpdate(addAction, mutableId);

    return objectName;
  }

  /**
   * Deletes a field, dynamic field, or field type from the mutable schema using the Schema API.
   * Deleting a field or dynamic field also deletes the copy fields it is the source or destination
   * of, as the Schema API refuses to delete a field that copy fields still refer to.
   */
  void deleteSchemaObject(
      String configSet, SchemaObjectType objectType, String name, ManagedIndexSchema schema)
      throws IOException, SolrServerException {
    String mutableId = getMutableId(configSet);
    List<SchemaRequest.Update> deletes = new ArrayList<>();
    if (objectType == SchemaObjectType.FIELD_TYPE) {
      deletes.add(new SchemaRequest.DeleteFieldType(name));
    } else {
      Map<String, List<String>> copyFields = new LinkedHashMap<>();
      List<SimpleOrderedMap<Object>> props =
          new ArrayList<>(schema.getCopyFieldProperties(false, Set.of(name), null));
      props.addAll(schema.getCopyFieldProperties(false, null, Set.of(name)));
      for (SimpleOrderedMap<Object> cf : props) {
        copyFields
            .computeIfAbsent((String) cf.get(IndexSchema.SOURCE), k -> new ArrayList<>())
            .add((String) cf.get(IndexSchema.DESTINATION));
      }
      copyFields.forEach(
          (source, dests) -> deletes.add(new SchemaRequest.DeleteCopyField(source, dests)));
      deletes.add(
          objectType == SchemaObjectType.FIELD
              ? new SchemaRequest.DeleteField(name)
              : new SchemaRequest.DeleteDynamicField(name));
    }
    log.info("Deleting {} {} from configSet {}", objectType, name, mutableId);
    processSchemaUpdate(new SchemaRequest.MultiUpdate(deletes), mutableId);
  }

  private void processSchemaUpdate(SchemaRequest.Update update, String mutableId)
      throws IOException, SolrServerException {
    SchemaResponse.UpdateResponse schemaResponse = update.process(cloudClient(), mutableId);
    Exception exc = schemaResponse.getException();
    if (exc instanceof SolrException) {
      throw (SolrException) exc;
    } else if (schemaResponse.getStatus() != 0) {
      throw new SolrException(SolrException.ErrorCode.SERVER_ERROR, exc);
    }
  }

  void reloadTempCollection(String mutableId, boolean delete)
      throws IOException, SolrServerException {
    if (delete) {
      log.debug("Deleting and re-creating existing collection {} after schema update", mutableId);
      CollectionAdminRequest.deleteCollection(mutableId).process(cloudClient());
      try {
        zkStateReader().waitForState(mutableId, 30, TimeUnit.SECONDS, Objects::isNull);
      } catch (InterruptedException | TimeoutException e) {
        throw new IOException(
            "Failed to see deleted collection " + mutableId + " reflected in cluster state",
            SolrZkClient.checkInterrupted(e));
      }
      createCollection(mutableId, mutableId);
      log.debug("Deleted and re-created existing collection: {}", mutableId);
    } else {
      // the Collections API reports replicas that failed to reload in the response, not by throwing
      Map<String, Object> failures =
          CollectionAdminRequest.reloadCollection(mutableId)
              .process(cloudClient())
              .getErrorMessages();
      if (failures != null && failures.size() > 0) {
        throw new SolrException(
            SolrException.ErrorCode.SERVER_ERROR,
            "Failed to reload " + mutableId + ": " + failures);
      }
      log.debug("Reloaded existing collection: {}", mutableId);
    }
  }

  Map<String, Object> updateSchemaObject(
      String configSet, Map<String, Object> updateJson, ManagedIndexSchema schemaBeforeUpdate)
      throws IOException, SolrServerException {
    String name = (String) updateJson.get("name");
    String mutableId = getMutableId(configSet);

    boolean needsRebuild = false;

    SolrException solrExc = null;
    String updateType;
    String updateError = null;

    if (updateJson.get("type") != null) {
      updateType = isDynamicFieldPattern(schemaBeforeUpdate, name) ? "dynamicField" : "field";
      try {
        needsRebuild = updateField(configSet, updateJson, schemaBeforeUpdate);
      } catch (SolrException exc) {
        if (exc.code() != 400) {
          throw exc;
        }
        solrExc = exc;
        updateError = solrExc.getMessage() + " Previous settings will be restored.";
      }
    } else {
      updateType = "type";
      needsRebuild = updateFieldType(configSet, name, updateJson, schemaBeforeUpdate);
    }

    // the update may have required a full rebuild of the index, otherwise, it's just a reload /
    // re-index sample
    reloadTempCollection(mutableId, needsRebuild);

    Map<String, Object> results = new HashMap<>();
    results.put("rebuild", needsRebuild);
    results.put("updateType", updateType);
    if (updateError != null) {
      results.put("updateError", updateError);
    }
    if (solrExc != null) {
      results.put("solrExc", solrExc);
    }
    return results;
  }

  protected boolean updateFieldType(
      String configSet,
      String typeName,
      Map<String, Object> updateJson,
      ManagedIndexSchema schemaBeforeUpdate) {
    boolean needsRebuild = false;

    Map<String, Object> typeAttrs =
        updateJson.entrySet().stream()
            .filter(e -> !removeFieldProps.contains(e.getKey()))
            .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));

    FieldType fieldType = schemaBeforeUpdate.getFieldTypeByName(typeName);

    // this is a field type
    Object multiValued = typeAttrs.get(MULTIVALUED);
    if (typeHasMultiValuedChange(multiValued, fieldType)) {
      needsRebuild = true;
      log.warn(
          "Re-building the temp collection for {} after type {} updated to multi-valued {}",
          configSet,
          typeName,
          multiValued);
    }

    // nice, the json for this field looks like
    // "synonymQueryStyle":
    // "org.apache.solr.parser.SolrQueryParserBase$SynonymQueryStyle:AS_SAME_TERM"
    if (typeAttrs.get("synonymQueryStyle") instanceof String synonymQueryStyle) {
      if (synonymQueryStyle.lastIndexOf(':') != -1) {
        typeAttrs.put(
            "synonymQueryStyle",
            synonymQueryStyle.substring(synonymQueryStyle.lastIndexOf(':') + 1));
      }
    }

    ManagedIndexSchema updatedSchema =
        schemaBeforeUpdate.replaceFieldType(
            fieldType.getTypeName(), (String) typeAttrs.get("class"), typeAttrs);
    updatedSchema.persistManagedSchema(false);

    return needsRebuild;
  }

  boolean updateField(
      String configSet, Map<String, Object> updateField, ManagedIndexSchema schemaBeforeUpdate)
      throws IOException, SolrServerException {
    String mutableId = getMutableId(configSet);

    String name = (String) updateField.get("name");
    String type = (String) updateField.get("type");
    String copyDest = (String) updateField.get("copyDest");
    Map<String, Object> fieldAttributes =
        updateField.entrySet().stream()
            .filter(e -> !removeFieldProps.contains(e.getKey()))
            .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));

    boolean needsRebuild = false;

    SchemaField schemaField = schemaBeforeUpdate.getField(name);
    boolean isDynamic = isDynamicFieldPattern(schemaBeforeUpdate, name);
    // a field only a dynamic field defines becomes an explicit field once edited
    boolean isNewExplicit = !isDynamic && !schemaBeforeUpdate.getFields().containsKey(name);
    String currentType = schemaField.getType().getTypeName();

    SimpleOrderedMap<Object> fromTypeProps;
    if (type.equals(currentType)) {
      // no type change, so just pull the current type's props (with defaults) as we'll use these
      // to determine which props get explicitly overridden on the field
      fromTypeProps =
          schemaBeforeUpdate.getFieldTypeByName(currentType).getNamedPropertyValues(true);
    } else {
      // validate type change
      FieldType newType = schemaBeforeUpdate.getFieldTypeByName(type);
      if (newType == null) {
        throw new SolrException(
            SolrException.ErrorCode.BAD_REQUEST,
            "Invalid update request for field "
                + name
                + "! Field type "
                + type
                + " doesn't exist!");
      }
      validateTypeChange(configSet, schemaField, newType);

      // type change looks valid
      fromTypeProps = newType.getNamedPropertyValues(true);
    }

    // the diff holds all the explicit properties not inherited from the type
    Map<String, Object> diff = new HashMap<>();
    for (Map.Entry<String, Object> e : fieldAttributes.entrySet()) {
      String attr = e.getKey();
      Object attrValue = e.getValue();
      if ("name".equals(attr) || "type".equals(attr)) {
        continue; // we don't want these in the diff map
      }

      if ("required".equals(attr)) {
        diff.put(attr, attrValue != null ? attrValue : false);
      } else if (SchemaMetadata.META.equals(attr)) {
        // field types do not pass metadata to their fields, so never drop it as "inherited"
        if (attrValue != null) {
          diff.put(attr, attrValue);
        }
      } else {
        Object fromType = fromTypeProps.get(attr);
        if (fromType == null || !fromType.equals(attrValue)) {
          diff.put(attr, attrValue);
        }
      }
    }

    // detect if they're trying to copy multivalued fields into a single-valued field
    Object multiValued = diff.get(MULTIVALUED);
    if (multiValued == null) {
      // mv not overridden explicitly, but we need the actual value, which will come from the new
      // type (if that changed) or the current field
      multiValued =
          type.equals(currentType)
              ? schemaField.multiValued()
              : schemaBeforeUpdate.getFieldTypeByName(type).isMultiValued();
    }

    if (!isDynamic && Boolean.FALSE.equals(multiValued)) {
      // make sure there are no mv source fields if this is a copy dest
      for (String src : schemaBeforeUpdate.getCopySources(name)) {
        SchemaField srcField = schemaBeforeUpdate.getField(src);
        if (srcField.multiValued()) {
          log.warn(
              "Cannot change multi-valued field {} to single-valued because it is a copy field destination for multi-valued field {}",
              name,
              src);
          multiValued = Boolean.TRUE;
          diff.put(MULTIVALUED, true);
          break;
        }
      }
    }

    if (Boolean.FALSE.equals(multiValued) && schemaField.multiValued()) {
      // changing from multi- to single value ... verify the data agrees ...
      validateMultiValuedChange(configSet, schemaField, Boolean.FALSE);
    }

    // switch from single-valued to multivalued requires a full rebuild
    // See SOLR-12185 ... if we're switching from single to multivalued, then it's a big operation
    if (fieldHasMultiValuedChange(multiValued, schemaField)) {
      needsRebuild = true;
      log.warn(
          "Need to rebuild the temp collection for {} after field {} updated to multi-valued {}",
          configSet,
          name,
          multiValued);
    }

    if (!needsRebuild) {
      // check term vectors too
      Boolean storeTermVector =
          (Boolean) fieldAttributes.getOrDefault("termVectors", Boolean.FALSE);
      if (schemaField.storeTermVector() != storeTermVector) {
        // cannot change termVectors w/o a full-rebuild
        needsRebuild = true;
      }
    }

    log.info("For {}, replacing field {} with attributes: {}", configSet, name, diff);
    final FieldType fieldType = schemaBeforeUpdate.getFieldTypeByName(type);
    ManagedIndexSchema updatedSchema;
    if (isDynamic) {
      updatedSchema = schemaBeforeUpdate.replaceDynamicField(name, fieldType, diff);
    } else if (isNewExplicit) {
      updatedSchema =
          schemaBeforeUpdate.addFields(
              List.of(schemaBeforeUpdate.newField(name, type, diff)), Map.of(), false);
    } else {
      updatedSchema = schemaBeforeUpdate.replaceField(name, fieldType, diff);
    }

    // persist the change before applying the copy-field updates
    updatedSchema.persistManagedSchema(false);

    if (!isDynamic) {
      applyCopyFieldUpdates(mutableId, copyDest, name, updatedSchema);
    }

    return needsRebuild;
  }

  /** Whether {@code name} is the pattern of a dynamic field, e.g. {@code *_s}. */
  static boolean isDynamicFieldPattern(IndexSchema schema, String name) {
    return schema.hasExplicitField(name) && !schema.getFields().containsKey(name);
  }

  protected void validateMultiValuedChange(String configSet, SchemaField field, Boolean multiValued)
      throws IOException {
    List<SolrInputDocument> docs = retrieveSampleDocs(configSet);
    if (!docs.isEmpty()) {
      boolean isMV = schemaSuggester.isMultiValued(field.getName(), docs);
      if (isMV && !multiValued) {
        throw new SolrException(
            SolrException.ErrorCode.BAD_REQUEST,
            "Cannot change field "
                + field.getName()
                + " to single-valued as some sample docs have multiple values!");
      }
    }
  }

  protected void validateTypeChange(String configSet, SchemaField field, FieldType toType)
      throws IOException {
    if ("_version_".equals(field.getName())) {
      throw new SolrException(
          SolrException.ErrorCode.BAD_REQUEST,
          "Cannot change type of the _version_ field; it must be a plong.");
    }
    List<SolrInputDocument> docs = retrieveSampleDocs(configSet);
    if (!docs.isEmpty()) {
      schemaSuggester.validateTypeChange(field, toType, docs);
    }
  }

  String getSampleDocsPathFromConfigSet(String configSet) {
    return "schemadesigner" + "/" + configSet + "_sampledocs.javabin";
  }

  void deleteStoredSampleDocs(String configSet) {
    cc.getFileStore().delete(getSampleDocsPathFromConfigSet(configSet));
  }

  @SuppressWarnings("unchecked")
  List<SolrInputDocument> retrieveSampleDocs(final String configSet) throws IOException {
    AtomicReference<List<SolrInputDocument>> docs = new AtomicReference<>(List.of());
    String path = getSampleDocsPathFromConfigSet(configSet);

    try {
      cc.getFileStore()
          .get(
              path,
              entry -> {
                try (InputStream is = entry.getInputStream()) {
                  docs.set((List<SolrInputDocument>) Utils.fromJavabin(is));
                } catch (IOException e) {
                  log.error("Error reading file content at path {}", path, e);
                }
              },
              true);
    } catch (FileNotFoundException e) {
      log.info("File at path {} not found.", path);
    }

    return docs.get();
  }

  void storeSampleDocs(final String configSet, List<SolrInputDocument> docs) throws IOException {
    docs.forEach(d -> d.removeField(VERSION_FIELD)); // remove _version_ field before storing ...
    storeSampleDocs(configSet, readAllBytes(() -> toJavabin(docs)));
  }

  protected void storeSampleDocs(String configSet, byte[] bytes) throws IOException {
    String path = getSampleDocsPathFromConfigSet(configSet);

    FileStoreAPI.MetaData meta = ClusterFileStore._createJsonMetaData(bytes, null);

    cc.getFileStore().put(new FileStore.FileEntry(ByteBuffer.wrap(bytes), meta, path));
  }

  /** Gets the stream, reads all the bytes, closes the stream. */
  static byte[] readAllBytes(IOSupplier<InputStream> hasStream) throws IOException {
    try (InputStream in = hasStream.get()) {
      return in.readAllBytes();
    }
  }

  protected String getManagedSchemaZkPath(final String configSet) {
    return getConfigSetZkPath(configSet, DEFAULT_MANAGED_SCHEMA_RESOURCE_NAME);
  }

  /** The contents of some or all of a configSet's files, used to roll back a failed update. */
  record ConfigSnapshot(String configSet, Map<String, byte[]> files, boolean allFiles) {}

  ConfigSnapshot snapshotConfig(String configSet, String schemaResourceName, boolean allFiles)
      throws IOException {
    ConfigSetService configSetService = cc.getConfigSetService();
    List<String> paths =
        allFiles
            ? configSetService.getAllConfigFiles(configSet).stream()
                .filter(path -> !path.endsWith("/"))
                .toList()
            : List.of(schemaResourceName);
    Map<String, byte[]> files = new HashMap<>();
    for (String path : paths) {
      byte[] data = configSetService.downloadFileFromConfig(configSet, path);
      if (data != null) {
        files.put(path, data);
      }
    }
    return new ConfigSnapshot(configSet, files, allFiles);
  }

  void restoreConfig(ConfigSnapshot snapshot) throws IOException {
    ConfigSetService configSetService = cc.getConfigSetService();
    if (snapshot.allFiles()) {
      List<String> added =
          configSetService.getAllConfigFiles(snapshot.configSet()).stream()
              .filter(path -> !path.endsWith("/") && !snapshot.files().containsKey(path))
              .toList();
      if (!added.isEmpty()) {
        configSetService.deleteFilesFromConfig(snapshot.configSet(), added);
      }
    }
    for (Map.Entry<String, byte[]> file : snapshot.files().entrySet()) {
      configSetService.uploadFileToConfig(
          snapshot.configSet(), file.getKey(), file.getValue(), true);
    }
  }

  ManagedIndexSchema enableNestedDocsFields(ManagedIndexSchema schema, boolean persist) {
    boolean madeChanges = false;

    if (!schema.hasExplicitField(ROOT_FIELD_NAME)) {
      Map<String, Object> fieldAttrs = Map.of("indexed", true, "stored", false);
      schema =
          (ManagedIndexSchema)
              schema.addField(schema.newField(ROOT_FIELD_NAME, "string", fieldAttrs), false);
      madeChanges = true;
    }

    if (!schema.hasExplicitField(NEST_PATH_FIELD_NAME)) {
      schema =
          (ManagedIndexSchema)
              schema.addField(
                  schema.newField(NEST_PATH_FIELD_NAME, NEST_PATH_FIELD_NAME, Map.of()), false);
      madeChanges = true;
    }

    if (madeChanges && persist) {
      schema.persistManagedSchema(false);
    }

    return schema;
  }

  ManagedIndexSchema deleteNestedDocsFieldsIfNeeded(ManagedIndexSchema schema, boolean persist) {
    List<String> toDelete = new ArrayList<>();
    if (schema.hasExplicitField(ROOT_FIELD_NAME)) {
      toDelete.add(ROOT_FIELD_NAME);
    }
    if (schema.hasExplicitField(NEST_PATH_FIELD_NAME)) {
      toDelete.add(NEST_PATH_FIELD_NAME);
    }
    if (!toDelete.isEmpty()) {
      schema = schema.deleteFields(toDelete);
      if (persist) {
        schema.persistManagedSchema(false);
      }
    }
    return schema;
  }

  SolrConfig loadSolrConfig(String configSet) {
    ZkSolrResourceLoader zkLoader = zkLoaderForConfigSet(configSet);
    return SolrConfig.readFromResourceLoader(zkLoader, SOLR_CONFIG_XML, null);
  }

  ManagedIndexSchema loadLatestSchema(String configSet) {
    return loadLatestSchema(loadSolrConfig(configSet));
  }

  /**
   * Makes the bundled {@code _multilingual} configset available, uploading it from {@code
   * server/solr/configsets} under the install dir the first time the designer needs it.
   *
   * @return false if it is neither in the config store nor bundled, e.g. in the slim distribution
   */
  boolean ensureMultilingualConfigSet() throws IOException {
    ConfigSetService configSetService = cc.getConfigSetService();
    if (configSetService.checkConfigExists(MULTILINGUAL_CONFIGSET_NAME)) {
      return true;
    }
    String installDir = EnvUtils.getProperty(CoreContainerProvider.SOLR_INSTALL_DIR);
    if (installDir == null) {
      return false;
    }
    Path confDir =
        Path.of(installDir, "server", "solr", "configsets", MULTILINGUAL_CONFIGSET_NAME, "conf");
    if (!Files.isDirectory(confDir)) {
      return false;
    }
    log.info("Uploading the {} configset from {}", MULTILINGUAL_CONFIGSET_NAME, confDir);
    configSetService.uploadConfig(MULTILINGUAL_CONFIGSET_NAME, confDir);
    return true;
  }

  List<Language> listAvailableLanguages() throws IOException {
    if (!ensureMultilingualConfigSet()) {
      return List.of();
    }
    return loadLatestSchema(MULTILINGUAL_CONFIGSET_NAME).getFieldTypes().values().stream()
        .filter(this::isTextType)
        .map(FieldType::getTypeName)
        .filter(name -> name.matches("text_[a-z]{2,3}"))
        .map(name -> name.substring(TEXT_PREFIX_LEN))
        .filter(code -> !includeLangIds.contains(code))
        .map(
            code -> {
              Language language = new Language();
              language.code = code;
              language.name =
                  switch (code) {
                    case "cjk" -> "CJK bigram";
                    default ->
                        new Locale.Builder()
                            .setLanguageTag(code)
                            .build()
                            .getDisplayLanguage(Locale.ENGLISH);
                  };
              return language;
            })
        .sorted(Comparator.comparing(language -> language.name))
        .toList();
  }

  ManagedIndexSchema loadLatestSchema(SolrConfig solrConfig) {
    ManagedIndexSchemaFactory factory = new ManagedIndexSchemaFactory();
    factory.init(SimpleOrderedMap.of());
    return factory.create(DEFAULT_MANAGED_SCHEMA_RESOURCE_NAME, solrConfig, null);
  }

  int getCurrentSchemaVersion(final String configSet) throws IOException {
    int currentVersion = -1;
    final String path = getManagedSchemaZkPath(configSet);
    try {
      Stat stat = cc.getZkController().getZkClient().exists(path, null);
      if (stat != null) {
        currentVersion = stat.getVersion();
      }
    } catch (KeeperException.NoNodeException notExists) {
      // safe to ignore
    } catch (KeeperException | InterruptedException e) {
      throw new IOException(
          "Error getting version for schema: " + configSet, SolrZkClient.checkInterrupted(e));
    }
    return currentVersion;
  }

  void createCollection(final String collection, final String configSet)
      throws IOException, SolrServerException {
    createCollection(collection, configSet, 1, 1);
  }

  void createCollection(
      final String collection, final String configSet, int numShards, int numReplicas)
      throws IOException, SolrServerException {
    RTimer timer = new RTimer();
    SolrResponse rsp =
        CollectionAdminRequest.createCollection(collection, configSet, numShards, numReplicas)
            .process(cloudClient());
    try {
      CollectionsHandler.waitForActiveCollection(collection, cc, rsp);
    } catch (KeeperException | InterruptedException e) {
      throw new IOException(
          "Failed waiting for new collection " + collection + " to reach the active state",
          SolrZkClient.checkInterrupted(e));
    }
    double tookMs = timer.getTime();
    log.debug(
        "Took {} ms to create new collection {} with configSet {}", tookMs, collection, configSet);
  }

  protected CloudSolrClient cloudClient() {
    return cc.getZkController().getSolrClient();
  }

  protected ZkStateReader zkStateReader() {
    return cc.getZkController().getZkStateReader();
  }

  boolean applyCopyFieldUpdates(
      String mutableId, String copyDest, String fieldName, ManagedIndexSchema schema)
      throws IOException, SolrServerException {
    boolean updated = false;

    if (copyDest == null || copyDest.trim().isEmpty()) {
      // delete all the copy field directives for this field
      Set<String> dests = explicitCopyDests(schema, fieldName);
      if (!dests.isEmpty()) {
        SchemaRequest.DeleteCopyField delAction =
            new SchemaRequest.DeleteCopyField(fieldName, new ArrayList<>(dests));
        SchemaResponse.UpdateResponse schemaResponse = delAction.process(cloudClient(), mutableId);
        if (schemaResponse.getStatus() != 0) {
          throw new SolrException(
              SolrException.ErrorCode.SERVER_ERROR, schemaResponse.getException());
        }
        updated = true;
      }
    } else {
      SchemaField field = schema.getField(fieldName);
      Set<String> desired = new HashSet<>();
      for (String dest : copyDest.trim().split(",")) {
        String toAdd = dest.trim();
        if (toAdd.equals(fieldName)) {
          continue; // cannot copy to self
        }

        // make sure the field exists and is multivalued if this field is
        SchemaField toAddField = schema.getFieldOrNull(toAdd);
        if (toAddField != null) {
          if (!field.multiValued() || toAddField.multiValued()) {
            desired.add(toAdd);
          } else {
            log.warn(
                "Skipping copy-field dest {} for {} because it is not multi-valued!",
                toAdd,
                fieldName);
          }
        } else {
          log.warn(
              "Skipping copy-field dest {} for {} because it doesn't exist!", toAdd, fieldName);
        }
      }
      // includes copy fields with a dynamic source pattern, which already apply
      Set<String> applied =
          schema.getCopyFieldsList(fieldName).stream()
              .map(cf -> cf.getDestination().getName())
              .collect(Collectors.toSet());
      Set<String> add =
          desired.stream()
              .filter(e -> !applied.contains(e))
              .collect(Collectors.toUnmodifiableSet());
      if (!add.isEmpty()) {
        SchemaRequest.AddCopyField addAction =
            new SchemaRequest.AddCopyField(fieldName, new ArrayList<>(add));
        SchemaResponse.UpdateResponse schemaResponse = addAction.process(cloudClient(), mutableId);
        if (schemaResponse.getStatus() != 0) {
          throw new SolrException(
              SolrException.ErrorCode.SERVER_ERROR, schemaResponse.getException());
        }
        updated = true;
      } // no additions ...

      // only explicit copy fields from this field can be deleted
      Set<String> del =
          explicitCopyDests(schema, fieldName).stream()
              .filter(e -> !desired.contains(e))
              .collect(Collectors.toUnmodifiableSet());
      if (!del.isEmpty()) {
        SchemaRequest.DeleteCopyField delAction =
            new SchemaRequest.DeleteCopyField(fieldName, new ArrayList<>(del));
        SchemaResponse.UpdateResponse schemaResponse = delAction.process(cloudClient(), mutableId);
        if (schemaResponse.getStatus() != 0) {
          throw new SolrException(
              SolrException.ErrorCode.SERVER_ERROR, schemaResponse.getException());
        }
        updated = true;
      } // no deletions ...
    }

    return updated;
  }

  /** Destinations of the copy fields whose source is exactly {@code fieldName}. */
  private static Set<String> explicitCopyDests(IndexSchema schema, String fieldName) {
    return schema.getCopyFieldsMap().getOrDefault(fieldName, List.of()).stream()
        .map(cf -> cf.getDestination().getName())
        .collect(Collectors.toSet());
  }

  protected boolean fieldHasMultiValuedChange(Object multiValued, SchemaField schemaField) {
    return (multiValued == null
        || (Boolean.TRUE.equals(multiValued) && !schemaField.multiValued())
        || (Boolean.FALSE.equals(multiValued) && schemaField.multiValued()));
  }

  protected boolean typeHasMultiValuedChange(Object multiValued, FieldType fieldType) {
    return (multiValued == null
        || (Boolean.TRUE.equals(multiValued) && !fieldType.isMultiValued())
        || (Boolean.FALSE.equals(multiValued) && fieldType.isMultiValued()));
  }

  ManagedIndexSchema syncLanguageSpecificObjectsAndFiles(
      String configSet,
      ManagedIndexSchema schema,
      List<String> langs,
      boolean dynamicEnabled,
      String copyFrom)
      throws IOException {
    if (!langs.isEmpty()) {
      // there's a subset of languages applied, so remove all the other langs
      schema = removeLanguageSpecificObjectsAndFiles(configSet, schema, langs);
    }

    // now restore any missing types / files for the languages we need, optionally adding back
    // dynamic fields too
    schema = restoreLanguagesFromSources(configSet, schema, langs, dynamicEnabled, copyFrom);

    schema.persistManagedSchema(false);
    return schema;
  }

  private ManagedIndexSchema restoreLanguagesFromSources(
      String configSet,
      ManagedIndexSchema schema,
      List<String> langs,
      boolean dynamicEnabled,
      String copyFrom)
      throws IOException {
    if (!MULTILINGUAL_CONFIGSET_NAME.equals(copyFrom)) {
      schema =
          restoreLanguageSpecificObjectsAndFiles(
              configSet, schema, langs, dynamicEnabled, copyFrom);
    }
    if (ensureMultilingualConfigSet()) {
      schema =
          restoreLanguageSpecificObjectsAndFiles(
              configSet, schema, langs, dynamicEnabled, MULTILINGUAL_CONFIGSET_NAME);
    }
    return schema;
  }

  protected ManagedIndexSchema removeLanguageSpecificObjectsAndFiles(
      String configSet, ManagedIndexSchema schema, List<String> langs) throws IOException {
    final Set<String> languages = new HashSet<>(includeLangIds);
    languages.addAll(langs);

    final Set<String> usedTypes =
        schema.getFields().values().stream()
            .map(f -> f.getType().getTypeName())
            .collect(Collectors.toSet());

    final Set<String> usedLangs =
        schema.getFields().values().stream()
            .filter(f -> isTextType(f.getType()))
            .map(f -> languageOfType(f.getType().getTypeName()))
            .collect(Collectors.toSet());

    // don't remove types / files for langs that are explicitly being used by a field
    languages.addAll(usedLangs);

    Map<String, FieldType> types = schema.getFieldTypes();
    final Set<String> toRemove =
        types.values().stream()
            .filter(this::isTextType)
            .map(FieldType::getTypeName)
            .filter(typeName -> !languages.contains(languageOfType(typeName)))
            .filter(t -> !usedTypes.contains(t)) // not explicitly used by a field
            .collect(Collectors.toSet());

    // find dynamic fields that refer to the types we're removing ...
    List<String> toRemoveDF =
        Arrays.stream(schema.getDynamicFields())
            .filter(df -> toRemove.contains(df.getPrototype().getType().getTypeName()))
            .map(df -> df.getPrototype().getName())
            .collect(Collectors.toList());

    schema = schema.deleteDynamicFields(toRemoveDF);
    schema = schema.deleteFieldTypes(toRemove);

    SolrZkClient zkClient = cc.getZkController().getZkClient();
    final String configPathInZk = ZkConfigSetService.CONFIGS_ZKNODE + ZNODE_PATH_DELIM + configSet;
    final Set<String> toRemoveFiles = new HashSet<>();
    final Set<String> langExt = languages.stream().map(l -> "_" + l).collect(Collectors.toSet());
    try {
      ZkMaintenanceUtils.traverseZkTree(
          zkClient,
          configPathInZk,
          ZkMaintenanceUtils.VISIT_ORDER.VISIT_POST,
          path -> {
            if (!isMatchingLangOrNonLangFile(path, langExt)) toRemoveFiles.add(path);
          });
    } catch (KeeperException.NoNodeException nne) {
      // no-op
    } catch (KeeperException | InterruptedException e) {
      throw new IOException(
          "Failed to traverse znode path: " + configPathInZk, SolrZkClient.checkInterrupted(e));
    }

    for (String path : toRemoveFiles) {
      try {
        zkClient.delete(path, -1);
      } catch (KeeperException.NoNodeException nne) {
        // no-op
      } catch (KeeperException | InterruptedException e) {
        throw new IOException("Failed to delete znode: " + path, SolrZkClient.checkInterrupted(e));
      }
    }

    return schema;
  }

  protected ManagedIndexSchema restoreLanguageSpecificObjectsAndFiles(
      String configSet,
      ManagedIndexSchema schema,
      List<String> langs,
      boolean dynamicEnabled,
      String copyFrom)
      throws IOException {
    // pull the dynamic fields from the copyFrom schema
    ManagedIndexSchema copyFromSchema = loadLatestSchema(copyFrom);

    final Set<String> langSet = new HashSet<>(includeLangIds);
    langSet.addAll(langs);

    boolean restoreAllLangs = langs.isEmpty();

    final Set<String> langFilesToRestore = new HashSet<>();

    // Restore missing files
    SolrZkClient zkClient = zkStateReader().getZkClient();
    String configPathInZk = ZkConfigSetService.CONFIGS_ZKNODE + ZNODE_PATH_DELIM + copyFrom;
    final Set<String> langExt = langSet.stream().map(l -> "_" + l).collect(Collectors.toSet());
    try {
      ZkMaintenanceUtils.traverseZkTree(
          zkClient,
          configPathInZk,
          ZkMaintenanceUtils.VISIT_ORDER.VISIT_POST,
          path -> {
            if (path.endsWith(".txt")) {
              if (restoreAllLangs) {
                langFilesToRestore.add(path);
                return;
              }

              final String pathWoExt = path.substring(0, path.length() - 4);
              for (String lang : langExt) {
                if (pathWoExt.endsWith(lang)) {
                  langFilesToRestore.add(path);
                  break;
                }
              }
            }
          });
    } catch (KeeperException.NoNodeException nne) {
      // no-op
    } catch (KeeperException | InterruptedException e) {
      throw new IOException(
          "Failed to traverse znode path: " + configPathInZk, SolrZkClient.checkInterrupted(e));
    }

    if (!langFilesToRestore.isEmpty()) {
      final String replacePathDir = "/" + configSet;
      final String origPathDir = "/" + copyFrom;
      for (String path : langFilesToRestore) {
        String copyToPath = path.replace(origPathDir, replacePathDir);
        try {
          // Only restore files that are missing -- do not overwrite an existing file with the
          // copyFrom version.
          if (!zkClient.exists(copyToPath)) {
            zkClient.makePath(copyToPath, false);
            zkClient.setData(copyToPath, zkClient.getData(path, null, null));
          }
        } catch (KeeperException | InterruptedException e) {
          throw new IOException(
              "Failed to restore file at znode path: " + copyToPath,
              SolrZkClient.checkInterrupted(e));
        }
      }
    }

    // Restore field types
    final Map<String, FieldType> existingTypes = schema.getFieldTypes();
    List<FieldType> addTypes =
        copyFromSchema.getFieldTypes().values().stream()
            .filter(
                t ->
                    isLangTextType(t, restoreAllLangs ? null : langSet)
                        && !existingTypes.containsKey(t.getTypeName()))
            .collect(Collectors.toList());
    if (!addTypes.isEmpty()) {
      schema = schema.addFieldTypes(addTypes, false);
    }

    if (dynamicEnabled) {
      // restore language specific dynamic fields
      final Set<String> existingDynFields =
          Arrays.stream(schema.getDynamicFieldPrototypes())
              .map(SchemaField::getName)
              .collect(Collectors.toSet());

      final Set<String> langFieldTypeNames =
          schema.getFieldTypes().values().stream()
              .filter(t -> isLangTextType(t, restoreAllLangs ? null : langSet))
              .map(FieldType::getTypeName)
              .collect(Collectors.toSet());

      final ManagedIndexSchema targetSchema = schema;
      List<SchemaField> addDynFields =
          Arrays.stream(copyFromSchema.getDynamicFields())
              .map(IndexSchema.DynamicField::getPrototype)
              .filter(prototype -> langFieldTypeNames.contains(prototype.getType().getTypeName()))
              .filter(prototype -> !existingDynFields.contains(prototype.getName()))
              .map(
                  prototype ->
                      targetSchema.newDynamicField(
                          prototype.getName(),
                          prototype.getType().getTypeName(),
                          argsWithMetadata(prototype)))
              .collect(Collectors.toList());
      if (!addDynFields.isEmpty()) {
        schema = schema.addDynamicFields(addDynFields, null, false);
      }
    } else {
      schema = removeDynamicFields(schema);
    }

    return schema;
  }

  private boolean isMatchingLangOrNonLangFile(final String path, final Set<String> langs) {
    if (!path.endsWith(".txt")) return true; // not a .txt file, always include

    int slashAt = path.lastIndexOf('/');
    String fileName = slashAt != -1 ? path.substring(slashAt + 1) : "";
    if (!fileName.contains("_"))
      return true; // looking for file names like stopwords_en.txt, not a match, so skip it

    // remove the .txt extension
    final String pathWoExt = fileName.substring(0, fileName.length() - 4);
    for (String lang : langs) {
      if (pathWoExt.endsWith(lang)) {
        return true;
      }
    }

    // if we fall through to here, then the file should be excluded
    return false;
  }

  private boolean isTextType(final FieldType t) {
    return t.getTypeName().startsWith("text_") && TextField.class.equals(t.getClass());
  }

  private boolean isLangTextType(final FieldType t, final Set<String> langSet) {
    return isTextType(t) && (langSet == null || langSet.contains(languageOfType(t.getTypeName())));
  }

  private static Map<String, Object> argsWithMetadata(SchemaField field) {
    Map<String, Object> args = new HashMap<>(field.getArgs());
    if (!field.getMetadata().isEmpty()) {
      args.put(SchemaMetadata.META, field.getMetadata().toMap());
    }
    return args;
  }

  private static String languageOfType(String textTypeName) {
    return languageOf(textTypeName.substring(TEXT_PREFIX_LEN));
  }

  /**
   * The language id of a text type or dynamic field suffix, i.e. the part before any variant
   * suffix, so {@code general_rev} is {@code general} and {@code en_splitting} is {@code en}.
   */
  static String languageOf(String suffix) {
    int underscoreAt = suffix.indexOf('_');
    return underscoreAt == -1 ? suffix : suffix.substring(0, underscoreAt);
  }

  /**
   * Removes the dynamic fields, except those that copyFields or field types (e.g. the {@code
   * amountLongSuffix} of a currency field type) rely on, since the schema can't load without them.
   */
  protected ManagedIndexSchema removeDynamicFields(ManagedIndexSchema schema) {
    Set<String> requiredNames = new HashSet<>();
    for (SimpleOrderedMap<Object> copyField : schema.getCopyFieldProperties(false, null, null)) {
      for (String key : List.of(IndexSchema.SOURCE, IndexSchema.DESTINATION)) {
        String name = (String) copyField.get(key);
        if (!schema.hasExplicitField(name)) {
          requiredNames.add(name);
        }
      }
    }
    for (FieldType fieldType : schema.getFieldTypes().values()) {
      for (Map.Entry<String, Object> arg : fieldType.getNamedPropertyValues(false)) {
        if (arg.getKey().endsWith("Suffix") && arg.getValue() instanceof String suffix) {
          requiredNames.add("subfield" + suffix);
        }
      }
    }
    List<String> dynamicFieldNames =
        Arrays.stream(schema.getDynamicFields())
            .filter(df -> requiredNames.stream().noneMatch(df::matches))
            .map(f -> f.getPrototype().getName())
            .collect(Collectors.toList());
    if (!dynamicFieldNames.isEmpty()) {
      schema = schema.deleteDynamicFields(dynamicFieldNames);
    }
    return schema;
  }

  protected ManagedIndexSchema restoreDynamicFields(
      String configSet, ManagedIndexSchema schema, List<String> langs, String copyFrom)
      throws IOException {
    schema = restoreLanguagesFromSources(configSet, schema, langs, true, copyFrom);
    // pull the dynamic fields from the copyFrom schema
    ManagedIndexSchema copyFromSchema = loadLatestSchema(copyFrom);
    IndexSchema.DynamicField[] dynamicFields = copyFromSchema.getDynamicFields();
    if (dynamicFields.length == 0 && !DEFAULT_CONFIGSET_NAME.equals(copyFrom)) {
      copyFromSchema = loadLatestSchema(DEFAULT_CONFIGSET_NAME);
      dynamicFields = copyFromSchema.getDynamicFields();
    }

    if (dynamicFields.length == 0) {
      return schema;
    }

    final Set<String> existingDFNames =
        Arrays.stream(schema.getDynamicFields())
            .map(df -> df.getPrototype().getName())
            .collect(Collectors.toSet());
    List<SchemaField> toAdd =
        Arrays.stream(dynamicFields)
            .map(IndexSchema.DynamicField::getPrototype)
            .filter(prototype -> !existingDFNames.contains(prototype.getName()))
            .collect(Collectors.toList());

    // only restore language specific dynamic fields that match our langSet
    if (!langs.isEmpty()) {
      final Set<String> langSet = new HashSet<>(includeLangIds);
      langSet.addAll(langs);
      toAdd =
          toAdd.stream()
              .filter(
                  df ->
                      !df.getName().startsWith("*_txt_")
                          || langSet.contains(
                              languageOf(df.getName().substring("*_txt_".length()))))
              .collect(Collectors.toList());
    }

    if (!toAdd.isEmpty()) {
      // grab any field types that need to be re-added
      final Map<String, FieldType> fieldTypes = schema.getFieldTypes();
      List<FieldType> addTypes =
          toAdd.stream()
              .map(SchemaField::getType)
              .filter(t -> !fieldTypes.containsKey(t.getTypeName()))
              .collect(Collectors.toList());
      if (!addTypes.isEmpty()) {
        schema = schema.addFieldTypes(addTypes, false);
      }

      schema = schema.addDynamicFields(toAdd, null, true);
    }

    return schema;
  }

  void checkSchemaVersion(String configSet, final int versionInRequest, int currentVersion)
      throws IOException {
    if (versionInRequest < 0) {
      return; // don't enforce the version check
    }

    if (currentVersion == -1) {
      currentVersion = getCurrentSchemaVersion(configSet);
    }

    if (currentVersion != versionInRequest) {
      if (configSet.startsWith(DESIGNER_PREFIX)) {
        configSet = configSet.substring(DESIGNER_PREFIX.length());
      }
      throw new SolrException(
          SolrException.ErrorCode.CONFLICT,
          "Your schema version "
              + versionInRequest
              + " for "
              + configSet
              + " is out-of-date; current version is: "
              + currentVersion
              + ". Perhaps another user also updated the schema while you were editing it? You'll need to retry your update after the schema is refreshed.");
    }
  }

  List<String> listConfigsInZk() throws IOException {
    return cc.getConfigSetService().listConfigs();
  }

  protected ZkSolrResourceLoader zkLoaderForConfigSet(final String configSet) {
    SolrResourceLoader loader = cc.getResourceLoader();
    return new ZkSolrResourceLoader(
        loader.getInstancePath(), configSet, loader.getClassLoader(), cc.getZkController());
  }
}
