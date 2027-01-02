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
package org.apache.solr.schema;

import static org.apache.solr.client.api.model.SchemaChange.OPERATION_TYPE_PROP;
import static org.apache.solr.common.util.CommandOperation.ERR_MSGS;
import static org.apache.solr.schema.IndexSchema.MAX_CHARS;
import static org.apache.solr.schema.IndexSchema.NAME;
import static org.apache.solr.schema.IndexSchema.TYPE;
import static org.apache.solr.schema.SchemaManagerUtils.convertToMap;
import static org.apache.solr.schema.SchemaManagerUtils.convertToMapExcluding;

import java.io.IOException;
import java.io.InputStream;
import java.lang.invoke.MethodHandles;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.apache.solr.client.api.model.AddCopyFieldOperation;
import org.apache.solr.client.api.model.DeleteCopyFieldOperation;
import org.apache.solr.client.api.model.DeleteDynamicFieldOperation;
import org.apache.solr.client.api.model.DeleteFieldOperation;
import org.apache.solr.client.api.model.DeleteFieldTypeOperation;
import org.apache.solr.client.api.model.SchemaChange;
import org.apache.solr.client.api.model.SetSchemaMetaOperation;
import org.apache.solr.client.api.model.UpsertDynamicFieldOperation;
import org.apache.solr.client.api.model.UpsertFieldOperation;
import org.apache.solr.client.api.model.UpsertFieldTypeOperation;
import org.apache.solr.cloud.ZkController;
import org.apache.solr.cloud.ZkSolrResourceLoader;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.cloud.SolrZkClient;
import org.apache.solr.common.util.CommandOperation;
import org.apache.solr.common.util.NamedList;
import org.apache.solr.common.util.TimeSource;
import org.apache.solr.core.CoreDescriptor;
import org.apache.solr.core.SolrCore;
import org.apache.solr.core.SolrResourceLoader;
import org.apache.solr.handler.SolrConfigHandler;
import org.apache.solr.request.SolrQueryRequest;
import org.apache.solr.rest.BaseSolrResource;
import org.apache.solr.util.TimeOut;
import org.apache.zookeeper.KeeperException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A utility class to manipulate schema using the bulk mode. This class takes in all the commands
 * and processes them completely. It is an all or nothing operation.
 */
public class SchemaManager {
  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

  final SolrQueryRequest req;
  ManagedIndexSchema managedIndexSchema;
  int updateTimeOut;
  private Boolean reindexRequired;

  public SchemaManager(SolrQueryRequest req) {
    this.req = req;

    // The default timeout is 10 minutes when no BaseSolrResource.UPDATE_TIMEOUT_SECS is specified
    int defaultUpdateTimeOut = Integer.getInteger("solr.schemaUpdateTimeoutSeconds", 600);
    updateTimeOut =
        req.getParams().getInt(BaseSolrResource.UPDATE_TIMEOUT_SECS, defaultUpdateTimeOut);

    // If BaseSolrResource.UPDATE_TIMEOUT_SECS=0 or -1 then end time then we'll try for 10 mins (
    // default timeout )
    if (updateTimeOut < 1) {
      updateTimeOut = defaultUpdateTimeOut;
    }
  }

  /**
   * Whether the operations last applied need a reindex. Returns {@code false} only when they left
   * the schema unchanged except for metadata; otherwise returns {@code null}, because the manager
   * does not decide in general whether a change needs a reindex.
   */
  public Boolean getReindexRequired() {
    return reindexRequired;
  }

  // TODO Replace the error-list used here with something more intuitive?
  /**
   * Take in a set of schema commands and execute them. It tries to capture as many errors as
   * possible instead of failing at the first error it encounters
   *
   * @return List of errors. If the List is empty then the operation was successful.
   */
  public List<Map<String, Object>> performOperations(List<SchemaChange> ops) throws Exception {
    for (SchemaChange op : ops) {
      if (op == null || op.operationType == null) {
        throw new SolrException(
            SolrException.ErrorCode.BAD_REQUEST,
            "Every command needs an '" + OPERATION_TYPE_PROP + "'");
      }
      if (OpType.get(op.operationType) == null) {
        throw new SolrException(
            SolrException.ErrorCode.BAD_REQUEST, "No such operation: " + op.operationType);
      }
    }
    IndexSchema schema = req.getCore().getLatestSchema();
    if (schema instanceof ManagedIndexSchema && schema.isMutable()) {
      return doOperations(ops);
    } else {
      return List.of(Map.of(ERR_MSGS, "schema is not editable"));
    }
  }

  private List<Map<String, Object>> doOperations(List<SchemaChange> operations)
      throws InterruptedException, IOException, KeeperException {
    if (operations.isEmpty()) {
      return List.of();
    }
    TimeOut timeOut = new TimeOut(updateTimeOut, TimeUnit.SECONDS, TimeSource.NANO_TIME);
    SolrCore core = req.getCore();
    String errorMsg = "Unable to persist managed schema. ";
    List<Map<String, Object>> errors = new ArrayList<>();
    int latestVersion = -1;
    boolean appliedWithoutReload = false;

    synchronized (req.getSchema().getSchemaUpdateLock()) {
      while (!timeOut.hasTimedOut()) {
        managedIndexSchema = getFreshManagedSchema(req.getCore());
        boolean additiveOnly = canApplyWithoutReload(operations, managedIndexSchema);
        reindexRequired = null;
        // a batch that only adds elements cannot be metadata-only
        Object schemaBefore =
            !additiveOnly && canChangeOnlyMetadata(operations)
                ? withoutMetadata(managedIndexSchema)
                : null;
        for (SchemaChange op : operations) {
          OpType opType = OpType.get(op.operationType);
          try {
            String unknownProperties = SchemaManagerUtils.describeUnknownProperties(op);
            if (unknownProperties != null) {
              throw new SchemaOperationException(unknownProperties);
            }
            opType.perform(op, this);
          } catch (SchemaOperationException soe) {
            errors.add(
                Map.of(
                    op.operationType,
                    SchemaManagerUtils.convertToMap(op),
                    ERR_MSGS,
                    List.of(soe.getMessage())));
          }
        }
        if (!errors.isEmpty()) break;
        if (schemaBefore != null && schemaBefore.equals(withoutMetadata(managedIndexSchema))) {
          reindexRequired = Boolean.FALSE;
        }
        if (additiveOnly) {
          try {
            managedIndexSchema.persistManagedSchema(false);
            latestVersion = managedIndexSchema.getSchemaZkVersion();
            core.setLatestSchema(managedIndexSchema);
            appliedWithoutReload = true;
          } catch (ManagedIndexSchema.SchemaChangedInZkException e) {
            log.info("Schema was modified by another node. Retrying..");
            continue;
          } catch (SolrException e) {
            log.warn(errorMsg);
            errors = List.of(Map.of(CommandOperation.ERR_MSGS, errorMsg + e.getMessage()));
          }
          break;
        }
        SolrResourceLoader loader = req.getCore().getResourceLoader();
        if (loader instanceof ZkSolrResourceLoader zkLoader) {
          String schemaXml;
          try {
            schemaXml = managedIndexSchema.persistToString();
          } catch (SolrException e) {
            log.warn(errorMsg);
            errors = List.of(Map.of(CommandOperation.ERR_MSGS, errorMsg + e.getMessage()));
            break;
          }
          try {
            SolrConfigHandler configHandler =
                ((SolrConfigHandler) req.getCore().getRequestHandler("/config"));
            if (configHandler.getReloadLock().tryLock()) {
              try {
                latestVersion =
                    ZkController.persistConfigResourceToZooKeeper(
                        zkLoader,
                        managedIndexSchema.getSchemaZkVersion(),
                        managedIndexSchema.getResourceName(),
                        schemaXml.getBytes(StandardCharsets.UTF_8),
                        true);
                req.getCore()
                    .getCoreContainer()
                    .reload(req.getCore().getName(), req.getCore().uniqueId);
                break;
              } finally {
                configHandler.getReloadLock().unlock();
              }
            } else {
              log.info("Another reload is in progress. Not doing anything.");
            }
          } catch (ZkController.ResourceModifiedInZkException e) {
            log.info("Schema was modified by another node. Retrying..");
          }
        } else {
          try {
            // only for non cloud stuff
            managedIndexSchema.persistManagedSchema(false);
            core.setLatestSchema(managedIndexSchema);
            core.getCoreContainer().reload(core.getName(), core.uniqueId);
          } catch (SolrException e) {
            log.warn(errorMsg);
            errors = List.of(Map.of(CommandOperation.ERR_MSGS, errorMsg + e.getMessage()));
          }
          break;
        }
      }
    }
    if (req.getCore().getResourceLoader() instanceof ZkSolrResourceLoader) {
      // Don't block further schema updates while waiting for a pending update to propagate to other
      // replicas. This reduces the likelihood of a (time-limited) distributed deadlock during
      // concurrent schema updates.
      waitForOtherReplicasToUpdate(timeOut, latestVersion);
    } else if (appliedWithoutReload) {
      // Outside the schema update lock: autowarming can take a long time.
      openSearcherWithLatestSchema(core);
    }
    if (errors.isEmpty() && timeOut.hasTimedOut()) {
      log.warn("{} Timed out", errorMsg);
      errors = List.of(Map.of(CommandOperation.ERR_MSGS, errorMsg + "Timed out."));
    }
    return errors;
  }

  /**
   * Operations that can leave the schema unchanged except for metadata: those that replace an
   * element, and {@code set-schema-meta}, which changes nothing else.
   */
  private static final Set<OpType> METADATA_ONLY_CANDIDATES =
      EnumSet.of(
          OpType.REPLACE_FIELD,
          OpType.REPLACE_DYNAMIC_FIELD,
          OpType.REPLACE_FIELD_TYPE,
          OpType.UPSERT_FIELD,
          OpType.UPSERT_DYNAMIC_FIELD,
          OpType.UPSERT_FIELD_TYPE,
          OpType.SET_SCHEMA_META);

  /** Whether every operation in the batch is one of {@link #METADATA_ONLY_CANDIDATES}. */
  private static boolean canChangeOnlyMetadata(List<SchemaChange> operations) {
    return operations.stream()
        .allMatch(op -> METADATA_ONLY_CANDIDATES.contains(OpType.get(op.operationType)));
  }

  /**
   * The schema properties except metadata, as a copy that compares with {@code equals}. The order
   * of properties within an element is not significant, but that of lists is, so a reordered
   * analyzer chain is a change.
   */
  private static Object withoutMetadata(IndexSchema schema) {
    return comparable(schema.getNamedPropertyValues(false));
  }

  private static Object comparable(Object value) {
    if (value instanceof NamedList<?> list) {
      Map<String, List<Object>> byName = new HashMap<>();
      list.forEach(
          e ->
              byName
                  .computeIfAbsent(e.getKey(), k -> new ArrayList<>())
                  .add(comparable(e.getValue())));
      return byName;
    }
    if (value instanceof Map<?, ?> map) {
      Map<String, List<Object>> byName = new HashMap<>();
      map.forEach(
          (k, v) ->
              byName.computeIfAbsent(String.valueOf(k), n -> new ArrayList<>()).add(comparable(v)));
      return byName;
    }
    if (value instanceof Collection<?> collection) {
      return collection.stream().map(SchemaManager::comparable).toList();
    }
    return value;
  }

  /**
   * Whether the batch only adds schema elements, so it can be applied without a core reload. The v2
   * single-field endpoint tags additions as upsert-field; such an operation is additive only when
   * its target is absent from the schema this round started with. Classification is against that
   * round-start schema, not the batch's intermediate state: what matters for the reload decision is
   * the net effect on the schema the core had before the request.
   */
  private static boolean canApplyWithoutReload(List<SchemaChange> operations, IndexSchema schema) {
    for (SchemaChange op : operations) {
      OpType opType = OpType.get(op.operationType);
      if (opType == OpType.UPSERT_FIELD) {
        // note: explicit includes dynamic fields
        opType =
            schema.hasExplicitField(((UpsertFieldOperation) op).name)
                ? OpType.REPLACE_FIELD
                : OpType.ADD_FIELD;
      }
      if (opType == OpType.UPSERT_DYNAMIC_FIELD) {
        opType =
            hasDynamicField(schema, ((UpsertDynamicFieldOperation) op).name)
                ? OpType.REPLACE_DYNAMIC_FIELD
                : OpType.ADD_DYNAMIC_FIELD;
      }
      if (opType != OpType.ADD_FIELD
          && opType != OpType.ADD_DYNAMIC_FIELD
          && opType != OpType.ADD_COPY_FIELD) {
        return false;
      }
    }
    return true;
  }

  private static boolean hasDynamicField(IndexSchema schema, String regex) {
    return Arrays.stream(schema.dynamicFields).anyMatch(df -> df.getRegex().equals(regex));
  }

  /**
   * Lets queries see the new schema without a commit in standalone mode (SOLR-13795). In SolrCloud,
   * replicas pick it up on their next searcher reopen.
   */
  private static void openSearcherWithLatestSchema(SolrCore core) throws InterruptedException {
    Future<?>[] waitSearcher = new Future<?>[1];
    try {
      core.getSearcher(true, false, waitSearcher);
      if (waitSearcher[0] != null) {
        waitSearcher[0].get();
      }
    } catch (ExecutionException | SolrException e) {
      throw new SolrException(
          SolrException.ErrorCode.SERVER_ERROR,
          "Schema was persisted, but the searcher could not be reopened",
          e);
    }
  }

  private void waitForOtherReplicasToUpdate(TimeOut timeOut, int latestVersion) {
    SolrCore core = req.getCore();
    CoreDescriptor cd = core.getCoreDescriptor();
    String collection = cd.getCollectionName();
    if (collection != null) {
      if (timeOut.hasTimedOut()) {
        throw new SolrException(
            SolrException.ErrorCode.SERVER_ERROR,
            "Not enough time left to update replicas. However, the schema is updated already.");
      }
      ManagedIndexSchema.waitForSchemaZkVersionAgreement(
          collection,
          cd.getCloudDescriptor().getCoreNodeName(),
          latestVersion,
          core.getCoreContainer().getZkController(),
          (int) timeOut.timeLeft(TimeUnit.SECONDS));
    }
  }

  /**
   * Represents an error encountered while processing a schema-change operation
   *
   * <p>Does not necessarily terminate schema modification, in the case of bulk operations.
   */
  private static class SchemaOperationException extends Exception {
    public SchemaOperationException() {
      super();
    }

    public SchemaOperationException(String message) {
      super(message);
    }
  }

  /**
   * Destinations of the copy-field rules that the in-progress schema declares for the given source.
   *
   * <p>Covers dynamic (i.e. glob) rules as well as explicit ones.
   */
  private List<String> destinationsOf(String source) {
    return managedIndexSchema.getCopyFieldProperties(false, Set.of(source), null).stream()
        .map(properties -> (String) properties.get(IndexSchema.DESTINATION))
        .toList();
  }

  private static DeleteCopyFieldOperation deleteCopyFieldOp(
      String source, List<String> destinations) {
    final var op = new DeleteCopyFieldOperation();
    op.operationType = "delete-copy-field";
    op.source = source;
    op.destinations = destinations;
    return op;
  }

  private boolean deleteCopyFields(
      DeleteCopyFieldOperation operation, SolrException.ErrorCode missingRuleErrorCode)
      throws SchemaOperationException {
    String source = ensureNotNull("source", operation.source);
    List<String> destinations = ensureNotNull("dest", operation.destinations);
    try {
      managedIndexSchema =
          managedIndexSchema.deleteCopyFields(Map.of(source, destinations), missingRuleErrorCode);
      return true;
    } catch (Exception e) {
      if (e instanceof SolrException exception
          && exception.code() == SolrException.ErrorCode.NOT_FOUND.code) {
        throw exception;
      }
      log.error("Could not delete copy field", e);
      throw new SchemaOperationException(getErrorStr(e));
    }
  }

  private static <T> T ensureNotNull(String name, T value) throws SchemaOperationException {
    if (value == null) {
      throw new SchemaOperationException("'" + name + "' is a required field");
    }

    return value;
  }

  public enum OpType {
    ADD_FIELD_TYPE("add-field-type") {
      @Override
      public boolean perform(SchemaChange op, SchemaManager mgr) throws SchemaOperationException {
        final var addFieldTypeOp = (UpsertFieldTypeOperation) op;
        String name = ensureNotNull("name", addFieldTypeOp.name);
        String className = ensureNotNull("class", addFieldTypeOp.propertyClass);
        try {
          FieldType fieldType =
              mgr.managedIndexSchema.newFieldType(name, className, convertToMap(addFieldTypeOp));
          mgr.managedIndexSchema = mgr.managedIndexSchema.addFieldTypes(List.of(fieldType), false);
          return true;
        } catch (Exception e) {
          log.error("Could not add field type.", e);
          throw new SchemaOperationException(getErrorStr(e));
        }
      }
    },
    ADD_COPY_FIELD("add-copy-field") {
      @Override
      public boolean perform(SchemaChange op, SchemaManager mgr) throws SchemaOperationException {
        final var addCopyFieldOp = (AddCopyFieldOperation) op;
        String src = ensureNotNull("source", addCopyFieldOp.source);
        List<String> dests = ensureNotNull("dest", addCopyFieldOp.destinations);

        // If maxChars is not specified, there is no limit on copied chars
        final var maxChars =
            addCopyFieldOp.maxChars == null ? CopyField.UNLIMITED : addCopyFieldOp.maxChars;
        if (maxChars < 0) {
          throw new SchemaOperationException(MAX_CHARS + " '" + maxChars + "' is negative.");
        }

        try {
          mgr.managedIndexSchema = mgr.managedIndexSchema.addCopyFields(src, dests, maxChars);
          return true;
        } catch (Exception e) {
          log.error("Could not add copy field", e);
          throw new SchemaOperationException(getErrorStr(e));
        }
      }
    },
    UPSERT_COPY_FIELD("upsert-copy-field") { // Internal only, to support v2 API
      @Override
      public boolean perform(SchemaChange op, SchemaManager mgr) throws SchemaOperationException {
        final var upsertOp = (AddCopyFieldOperation) op;
        String source = ensureNotNull("source", upsertOp.source);
        ensureNotNull("dest", upsertOp.destinations);

        // Runs against mgr.managedIndexSchema, which doOperations refreshes under the schema
        // update lock, so the rules being replaced are the ones actually in effect.  Computing
        // this outside would go stale whenever doOperations retries.
        final var existing = mgr.destinationsOf(source);
        if (!existing.isEmpty()) {
          DELETE_COPY_FIELD.perform(deleteCopyFieldOp(source, existing), mgr);
        }
        return ADD_COPY_FIELD.perform(op, mgr);
      }
    },
    APPEND_COPY_FIELD("append-copy-field") { // Internal only, to support v2 API
      @Override
      public boolean perform(SchemaChange op, SchemaManager mgr) throws SchemaOperationException {
        final var appendOp = (AddCopyFieldOperation) op;
        String source = ensureNotNull("source", appendOp.source);
        List<String> dests = ensureNotNull("dest", appendOp.destinations);

        // 'add-copy-field' does not check for duplicates, so a destination the source already
        // copies to would be registered twice and copied twice at index time.
        final var existing = Set.copyOf(mgr.destinationsOf(source));
        final var toAdd =
            dests.stream().distinct().filter(dest -> !existing.contains(dest)).toList();
        if (toAdd.isEmpty()) {
          return true;
        }

        // A fresh op rather than mutating the caller's: doOperations replays the same op objects
        // when it retries, and a narrowed list must not leak into the next attempt.
        final var addOp = new AddCopyFieldOperation();
        addOp.operationType = "add-copy-field";
        addOp.source = source;
        addOp.destinations = toAdd;
        addOp.maxChars = appendOp.maxChars;
        return ADD_COPY_FIELD.perform(addOp, mgr);
      }
    },
    UPSERT_FIELD("upsert-field") { // Internal only
      @Override
      public boolean perform(SchemaChange op, SchemaManager mgr) throws SchemaOperationException {
        final var addFieldOp = (UpsertFieldOperation) op;
        String name = ensureNotNull("name", addFieldOp.name);
        String type = ensureNotNull("type", addFieldOp.type);

        if (mgr.managedIndexSchema.fields.containsKey(addFieldOp.name)) {
          return OpType.REPLACE_FIELD.perform(op, mgr);
        } else {
          return OpType.ADD_FIELD.perform(op, mgr);
        }
      }
    },
    ADD_FIELD("add-field") {
      @Override
      public boolean perform(SchemaChange op, SchemaManager mgr) throws SchemaOperationException {
        final var addFieldOp = (UpsertFieldOperation) op;
        String name = ensureNotNull("name", addFieldOp.name);
        String type = ensureNotNull("type", addFieldOp.type);
        try {
          final String[] propsToOmit = new String[] {OPERATION_TYPE_PROP, NAME, TYPE};
          SchemaField field =
              mgr.managedIndexSchema.newField(
                  name, type, convertToMapExcluding(addFieldOp, propsToOmit));
          mgr.managedIndexSchema =
              mgr.managedIndexSchema.addFields(List.of(field), Map.of(), false);
          return true;
        } catch (Exception e) {
          log.error("Could not add field", e);
          throw new SchemaOperationException(getErrorStr(e));
        }
      }
    },
    UPSERT_DYNAMIC_FIELD("upsert-dynamic-field") { // Internal only
      @Override
      public boolean perform(SchemaChange op, SchemaManager mgr) throws SchemaOperationException {
        final var addDynFieldOp = (UpsertDynamicFieldOperation) op;
        String name = ensureNotNull("name", addDynFieldOp.name);

        if (hasDynamicField(mgr.managedIndexSchema, name)) {
          return OpType.REPLACE_DYNAMIC_FIELD.perform(op, mgr);
        } else {
          return OpType.ADD_DYNAMIC_FIELD.perform(op, mgr);
        }
      }
    },
    ADD_DYNAMIC_FIELD("add-dynamic-field") {
      @Override
      public boolean perform(SchemaChange op, SchemaManager mgr) throws SchemaOperationException {
        final var addDynFieldOp = (UpsertDynamicFieldOperation) op;
        String name = ensureNotNull("name", addDynFieldOp.name);
        String type = ensureNotNull("type", addDynFieldOp.type);
        try {
          final String[] propsToOmit = new String[] {OPERATION_TYPE_PROP, NAME, TYPE};
          SchemaField field =
              mgr.managedIndexSchema.newDynamicField(
                  name, type, convertToMapExcluding(addDynFieldOp, propsToOmit));
          mgr.managedIndexSchema =
              mgr.managedIndexSchema.addDynamicFields(List.of(field), Map.of(), false);
          return true;
        } catch (Exception e) {
          log.error("Could not add dynamic field", e);
          throw new SchemaOperationException(getErrorStr(e));
        }
      }
    },
    DELETE_FIELD_TYPE("delete-field-type") {
      @Override
      public boolean perform(SchemaChange op, SchemaManager mgr) throws SchemaOperationException {
        final var deleteFieldTypeOp = (DeleteFieldTypeOperation) op;
        String name = ensureNotNull("name", deleteFieldTypeOp.name);
        try {
          mgr.managedIndexSchema = mgr.managedIndexSchema.deleteFieldTypes(Set.of(name));
          return true;
        } catch (Exception e) {
          log.error("Could not delete field type", e);
          throw new SchemaOperationException(getErrorStr(e));
        }
      }
    },
    DELETE_COPY_FIELD("delete-copy-field") {
      @Override
      public boolean perform(SchemaChange op, SchemaManager mgr) throws SchemaOperationException {
        return mgr.deleteCopyFields(
            (DeleteCopyFieldOperation) op, SolrException.ErrorCode.BAD_REQUEST);
      }
    },
    DELETE_COPY_FIELD_BY_DESTINATION("delete-copy-field-by-destination") {
      @Override
      public boolean perform(SchemaChange op, SchemaManager mgr) throws SchemaOperationException {
        return mgr.deleteCopyFields(
            (DeleteCopyFieldOperation) op, SolrException.ErrorCode.NOT_FOUND);
      }
    },
    DELETE_FIELD("delete-field") {
      @Override
      public boolean perform(SchemaChange op, SchemaManager mgr) throws SchemaOperationException {
        final var deleteFieldOp = (DeleteFieldOperation) op;
        String name = ensureNotNull("name", deleteFieldOp.name);
        try {
          mgr.managedIndexSchema = mgr.managedIndexSchema.deleteFields(Set.of(name));
          return true;
        } catch (Exception e) {
          log.error("Could not delete field", e);
          throw new SchemaOperationException(getErrorStr(e));
        }
      }
    },
    DELETE_DYNAMIC_FIELD("delete-dynamic-field") {
      @Override
      public boolean perform(SchemaChange op, SchemaManager mgr) throws SchemaOperationException {
        final var deleteDynFieldOp = (DeleteDynamicFieldOperation) op;
        String name = ensureNotNull("name", deleteDynFieldOp.name);
        try {
          mgr.managedIndexSchema = mgr.managedIndexSchema.deleteDynamicFields(Set.of(name));
          return true;
        } catch (Exception e) {
          log.error("Could not delete dynamic field", e);
          throw new SchemaOperationException(getErrorStr(e));
        }
      }
    },
    UPSERT_FIELD_TYPE("upsert-field-type") { // Internal only, to support v2 API
      @Override
      public boolean perform(SchemaChange op, SchemaManager mgr) throws SchemaOperationException {
        final var upsertFieldTypeOp = (UpsertFieldTypeOperation) op;
        String name = ensureNotNull("name", upsertFieldTypeOp.name);

        if (mgr.managedIndexSchema.fieldTypes.containsKey(name)) {
          return OpType.REPLACE_FIELD_TYPE.perform(op, mgr);
        } else {
          return OpType.ADD_FIELD_TYPE.perform(op, mgr);
        }
      }
    },
    REPLACE_FIELD_TYPE("replace-field-type") {
      @Override
      public boolean perform(SchemaChange op, SchemaManager mgr) throws SchemaOperationException {
        final var replaceFieldTypeOp = (UpsertFieldTypeOperation) op;
        String name = ensureNotNull("name", replaceFieldTypeOp.name);
        String className = ensureNotNull("class", replaceFieldTypeOp.propertyClass);
        try {
          mgr.managedIndexSchema =
              mgr.managedIndexSchema.replaceFieldType(
                  name, className, convertToMap(replaceFieldTypeOp));
          return true;
        } catch (Exception e) {
          log.error("Could not replace field type", e);
          throw new SchemaOperationException(getErrorStr(e));
        }
      }
    },
    REPLACE_FIELD("replace-field") {
      @Override
      public boolean perform(SchemaChange op, SchemaManager mgr) throws SchemaOperationException {
        final var replaceFieldOp = (UpsertFieldOperation) op;
        String name = ensureNotNull("name", replaceFieldOp.name);
        String type = ensureNotNull("type", replaceFieldOp.type);
        FieldType ft = mgr.managedIndexSchema.getFieldTypeByName(type);
        if (ft == null) {
          throw new SchemaOperationException("No such field type '" + type + "'");
        }
        try {
          final String[] propsToOmit = new String[] {OPERATION_TYPE_PROP, NAME, TYPE};
          mgr.managedIndexSchema =
              mgr.managedIndexSchema.replaceField(
                  name, ft, convertToMapExcluding(replaceFieldOp, propsToOmit));
          return true;
        } catch (Exception e) {
          log.error("Could not replace field", e);
          throw new SchemaOperationException(getErrorStr(e));
        }
      }
    },
    SET_SCHEMA_META("set-schema-meta") {
      @Override
      public boolean perform(SchemaChange op, SchemaManager mgr) throws SchemaOperationException {
        final var setMetaOp = (SetSchemaMetaOperation) op;
        Map<String, Object> meta = ensureNotNull(SchemaMetadata.META, setMetaOp.meta);
        try {
          mgr.managedIndexSchema = mgr.managedIndexSchema.replaceSchemaMetadata(meta);
          return true;
        } catch (Exception e) {
          log.error("Could not set schema metadata", e);
          throw new SchemaOperationException(getErrorStr(e));
        }
      }
    },
    REPLACE_DYNAMIC_FIELD("replace-dynamic-field") {
      @Override
      public boolean perform(SchemaChange op, SchemaManager mgr) throws SchemaOperationException {
        final var replaceDynFieldOp = (UpsertDynamicFieldOperation) op;
        String name = ensureNotNull("name", replaceDynFieldOp.name);
        String type = ensureNotNull("type", replaceDynFieldOp.type);
        FieldType ft = mgr.managedIndexSchema.getFieldTypeByName(type);
        if (ft == null) {
          throw new SchemaOperationException("No such field type '" + type + "'");
        }
        try {
          final String[] propsToOmit = new String[] {OPERATION_TYPE_PROP, NAME, TYPE};
          mgr.managedIndexSchema =
              mgr.managedIndexSchema.replaceDynamicField(
                  name, ft, convertToMapExcluding(replaceDynFieldOp, propsToOmit));
          return true;
        } catch (Exception e) {
          log.error("Could not replace dynamic field", e);
          throw new SchemaOperationException(getErrorStr(e));
        }
      }
    };

    public abstract boolean perform(SchemaChange op, SchemaManager mgr)
        throws SchemaOperationException;

    public static OpType get(String label) {
      return Nested.OP_TYPES.get(label);
    }

    private static class Nested { // Initializes contained static map before any enum ctor
      static final Map<String, OpType> OP_TYPES = new HashMap<>();
    }

    private OpType(String label) {
      Nested.OP_TYPES.put(label, this);
    }
  }

  @SuppressWarnings(
      "ReferenceEquality") // detecting a self-referencing exception cause loop, by identity
  public static String getErrorStr(Exception e) {
    StringBuilder sb = new StringBuilder();
    Throwable cause = e;
    for (int i = 0; i < 5; i++) {
      sb.append(cause.getMessage()).append("\n");
      if (cause.getCause() == null || cause.getCause() == cause) break;
      cause = cause.getCause();
    }
    return sb.toString();
  }

  private ManagedIndexSchema getFreshManagedSchema(SolrCore core)
      throws IOException, KeeperException, InterruptedException {

    SolrResourceLoader resourceLoader = core.getResourceLoader();
    String schemaResourceName = core.getLatestSchema().getResourceName();
    if (resourceLoader instanceof ZkSolrResourceLoader zkLoader) {
      SolrZkClient zkClient = zkLoader.getZkController().getZkClient();
      String managedSchemaPath = zkLoader.getConfigSetZkPath() + "/" + schemaResourceName;
      try {
        if (!zkClient.exists(managedSchemaPath)) {
          String backupName =
              schemaResourceName + ManagedIndexSchemaFactory.UPGRADED_SCHEMA_EXTENSION;
          if (!zkClient.exists(zkLoader.getConfigSetZkPath() + "/" + backupName)) {
            log.warn(
                "Unable to retrieve fresh managed schema, neither {} nor {} exist.",
                schemaResourceName,
                backupName);
            // use current schema
            return (ManagedIndexSchema) core.getLatestSchema();
          } else {
            schemaResourceName = backupName;
          }
        }
      } catch (Exception e) {
        log.warn("Unable to retrieve fresh managed schema {}", schemaResourceName, e);
        // use current schema
        return (ManagedIndexSchema) core.getLatestSchema();
      }
      schemaResourceName = managedSchemaPath.substring(managedSchemaPath.lastIndexOf('/') + 1);
      InputStream in = resourceLoader.openResource(schemaResourceName);
      if (in instanceof ZkSolrResourceLoader.ZkByteArrayInputStream) {
        int version = ((ZkSolrResourceLoader.ZkByteArrayInputStream) in).getStat().getVersion();
        log.info("managed schema loaded . version : {} ", version);
        return new ManagedIndexSchema(
            core.getSolrConfig(),
            schemaResourceName,
            () ->
                IndexSchemaFactory.getParsedSchema(
                    in, zkLoader, core.getLatestSchema().getResourceName()),
            true,
            schemaResourceName,
            version,
            core.getLatestSchema().getSchemaUpdateLock());
      } else {
        return (ManagedIndexSchema) core.getLatestSchema();
      }
    } else {
      return (ManagedIndexSchema) core.getLatestSchema();
    }
  }
}
