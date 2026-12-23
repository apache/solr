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
package org.apache.solr.handler;

import static org.apache.solr.common.params.CommonParams.JSON;
import static org.apache.solr.schema.IndexSchema.SchemaProps.Handler.COPY_FIELDS;
import static org.apache.solr.schema.IndexSchema.SchemaProps.Handler.DYNAMIC_FIELDS;
import static org.apache.solr.schema.IndexSchema.SchemaProps.Handler.FIELDS;
import static org.apache.solr.schema.IndexSchema.SchemaProps.Handler.FIELD_TYPES;

import io.opentelemetry.api.common.Attributes;
import java.io.IOException;
import java.lang.invoke.MethodHandles;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.solr.api.Api;
import org.apache.solr.api.JerseyResource;
import org.apache.solr.client.api.model.SolrJerseyResponse;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.common.SolrErrorWrappingException;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.params.CommonParams;
import org.apache.solr.common.params.MapSolrParams;
import org.apache.solr.common.params.SolrParams;
import org.apache.solr.common.util.CommandOperation;
import org.apache.solr.common.util.StrUtils;
import org.apache.solr.core.SolrCore;
import org.apache.solr.handler.admin.api.GetSchema;
import org.apache.solr.handler.admin.api.GetSchemaField;
import org.apache.solr.handler.admin.api.UpdateSchema;
import org.apache.solr.handler.api.V2ApiUtils;
import org.apache.solr.metrics.SolrMetricsContext;
import org.apache.solr.request.SolrQueryRequest;
import org.apache.solr.request.SolrRequestHandler;
import org.apache.solr.response.SolrQueryResponse;
import org.apache.solr.rest.RestManager;
import org.apache.solr.schema.SchemaManager;
import org.apache.solr.schema.SchemaManagerUtils;
import org.apache.solr.schema.SchemaMetadata;
import org.apache.solr.security.AuthorizationContext;
import org.apache.solr.security.PermissionNameProvider;
import org.apache.solr.util.plugin.SolrCoreAware;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@SuppressWarnings({"unchecked"})
public class SchemaHandler extends RequestHandlerBase
    implements SolrCoreAware, PermissionNameProvider {
  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());
  private boolean isImmutableConfigSet = false;
  private SolrRequestHandler managedResourceRequestHandler;
  private SolrMetricsContext parentMetricsContext;

  // java.util factory collections do not accept null values, so we roll our own
  private static final Map<String, String> level2 = new HashMap<>();

  static {
    level2.put(FIELD_TYPES.nameLower, null);
    level2.put(FIELDS.nameLower, "fl");
    level2.put(DYNAMIC_FIELDS.nameLower, "fl");
    level2.put(COPY_FIELDS.nameLower, null);
  }
  ;

  @Override
  public void handleRequestBody(SolrQueryRequest req, SolrQueryResponse rsp) throws Exception {
    RequestHandlerUtils.setWt(req, JSON);
    final var httpMethod = (SolrRequest.METHOD) req.getContext().get("httpMethod");
    switch (httpMethod) {
      case SolrRequest.METHOD.POST:
        if (isImmutableConfigSet) {
          throw new SolrException(SolrException.ErrorCode.BAD_REQUEST, "ConfigSet is immutable");
        }
        if (req.getContentStreams() == null) {
          throw new SolrException(SolrException.ErrorCode.BAD_REQUEST, "no stream");
        }

        try {
          List<CommandOperation> ops = req.getCommands(false);
          List<Map<String, Object>> errs = CommandOperation.captureErrors(ops);
          if (!errs.isEmpty()) {
            throw new SolrErrorWrappingException(
                SolrException.ErrorCode.BAD_REQUEST, "error processing commands", errs);
          }

          final var operationList =
              ops.stream()
                  .map(co -> SchemaManagerUtils.convertToSchemaChangeOperations(co))
                  .collect(Collectors.toList());
          final var schemaManager = new SchemaManager(req);
          errs = schemaManager.performOperations(operationList);
          if (!errs.isEmpty()) {
            throw new SolrErrorWrappingException(
                SolrException.ErrorCode.BAD_REQUEST, "error processing commands", errs);
          }
          final var header = rsp.getResponseHeader();
          if (header != null && schemaManager.getReindexRequired() != null) {
            header.add("reindexRequired", schemaManager.getReindexRequired());
          }
        } catch (IOException e) {
          throw new SolrException(
              SolrException.ErrorCode.BAD_REQUEST,
              "Error reading input String " + e.getMessage(),
              e);
        }
        break;
      case SolrRequest.METHOD.GET:
        handleGET(req, rsp);
        break;
      default:
        throw getUnexpectedHttpMethodException(httpMethod.name());
    }
  }

  @Override
  public PermissionNameProvider.Name getPermissionName(AuthorizationContext ctx) {
    switch (ctx.getHttpMethod()) {
      case "GET":
        return PermissionNameProvider.Name.SCHEMA_READ_PERM;
      case "PUT":
      case "DELETE":
      case "POST":
        return PermissionNameProvider.Name.SCHEMA_EDIT_PERM;
      default:
        throw getUnexpectedHttpMethodException(ctx.getHttpMethod());
    }
  }

  public static SolrException getUnexpectedHttpMethodException(String methodName)
      throws SolrException {
    return new SolrException(
        SolrException.ErrorCode.BAD_REQUEST, "Unexpected HTTP method: " + methodName);
  }

  private void handleGET(SolrQueryRequest req, SolrQueryResponse rsp) {
    try {
      String path = (String) req.getContext().get("path");
      switch (path) {
        case "/schema":
          {
            // the schema.xml format is meant to reproduce the schema, so it includes the stored
            // metadata and never the derived keys, which a schema file must not contain
            final var params = req.getParams();
            final boolean schemaXml = "schema.xml".equals(params.get(CommonParams.WT));
            final boolean includeMetadata =
                params.getBool(
                    SchemaMetadata.INCLUDE_METADATA,
                    schemaXml || SchemaMetadata.INCLUDE_METADATA_DEFAULT);
            final boolean showSolrMetadata =
                !schemaXml && params.getBool(SchemaMetadata.SHOW_SOLR_METADATA, false);
            V2ApiUtils.squashIntoSolrResponseWithoutHeader(
                rsp,
                new GetSchema(req.getCore(), req.getSchema())
                    .getSchemaInfo(includeMetadata, showSolrMetadata));
            break;
          }
        case "/schema/version":
          {
            V2ApiUtils.squashIntoSolrResponseWithoutHeader(
                rsp, new GetSchema(req.getCore(), req.getSchema()).getSchemaVersion());
            break;
          }
        case "/schema/uniquekey":
          {
            V2ApiUtils.squashIntoSolrResponseWithoutHeader(
                rsp, new GetSchema(req.getCore(), req.getSchema()).getSchemaUniqueKey());
            break;
          }
        case "/schema/similarity":
          {
            V2ApiUtils.squashIntoSolrResponseWithoutHeader(
                rsp, new GetSchema(req.getCore(), req.getSchema()).getSchemaSimilarity());
            break;
          }
        case "/schema/name":
          {
            V2ApiUtils.squashIntoSolrResponseWithoutHeader(
                rsp, new GetSchema(req.getCore(), req.getSchema()).getSchemaName());
            break;
          }
        case "/schema/zkversion":
          {
            V2ApiUtils.squashIntoSolrResponseWithoutHeader(
                rsp,
                new GetSchema(req.getCore(), req.getSchema())
                    .getSchemaZkVersion(req.getParams().getInt("refreshIfBelowVersion", -1)));
            break;
          }
        default:
          {
            List<String> parts = StrUtils.splitSmart(path, '/', true);
            if (parts.size() > 1 && level2.containsKey(parts.get(1))) {
              String realName = parts.get(1);

              String pathParam = level2.get(realName); // Might be null
              if (parts.size() > 2 && pathParam != null) {
                req.setParams(
                    SolrParams.wrapDefaults(
                        new MapSolrParams(Map.of(pathParam, parts.get(2))), req.getParams()));
              }
              switch (realName) {
                case "fields":
                  {
                    if (parts.size() > 2) {
                      final var response =
                          new GetSchemaField(req.getSchema(), req.getParams())
                              .getFieldInfo(parts.get(2), null, null, null);
                      V2ApiUtils.squashIntoSolrResponseWithoutHeader(rsp, response);
                      copyWarnings(response, rsp);
                    } else {
                      V2ApiUtils.squashIntoSolrResponseWithoutHeader(
                          rsp,
                          new GetSchemaField(req.getSchema(), req.getParams())
                              .listSchemaFields(null, null));
                    }
                    return;
                  }
                case "copyfields":
                  {
                    V2ApiUtils.squashIntoSolrResponseWithoutHeader(
                        rsp, new GetSchemaField(req.getSchema(), req.getParams()).listCopyFields());
                    return;
                  }
                case "dynamicfields":
                  {
                    if (parts.size() > 2) {
                      final var response =
                          new GetSchemaField(req.getSchema(), req.getParams())
                              .getDynamicFieldInfo(parts.get(2), null, null);
                      V2ApiUtils.squashIntoSolrResponseWithoutHeader(rsp, response);
                      copyWarnings(response, rsp);
                    } else {
                      V2ApiUtils.squashIntoSolrResponseWithoutHeader(
                          rsp,
                          new GetSchemaField(req.getSchema(), req.getParams())
                              .listDynamicFields(null, null));
                    }
                    return;
                  }
                case "fieldtypes":
                  {
                    if (parts.size() > 2) {
                      V2ApiUtils.squashIntoSolrResponseWithoutHeader(
                          rsp,
                          new GetSchemaField(req.getSchema(), req.getParams())
                              .getFieldTypeInfo(parts.get(2), null, null));
                    } else {
                      V2ApiUtils.squashIntoSolrResponseWithoutHeader(
                          rsp,
                          new GetSchemaField(req.getSchema(), req.getParams())
                              .listSchemaFieldTypes(null, null));
                    }
                    return;
                  }
                default:
                  {
                    break;
                  }
              }
            }
            throw new SolrException(SolrException.ErrorCode.NOT_FOUND, "No such path " + path);
          }
      }

    } catch (Exception e) {
      rsp.setException(e);
    }
  }

  /** Appends the warnings in a v2 response header, if any, to those in the v1 response header. */
  static void copyWarnings(SolrJerseyResponse from, SolrQueryResponse to) {
    final var header = to.getResponseHeader();
    if (header == null
        || !(from.responseHeader.unknownProperties().get(GetSchemaField.WARNINGS)
            instanceof List<?> warnings)) {
      return;
    }
    final var merged = new ArrayList<Object>();
    final int index = header.indexOf(GetSchemaField.WARNINGS, 0);
    if (index >= 0 && header.getVal(index) instanceof Collection<?> existing) {
      merged.addAll(existing);
    }
    merged.addAll(warnings);
    if (index >= 0) {
      header.setVal(index, merged);
    } else {
      header.add(GetSchemaField.WARNINGS, merged);
    }
  }

  private static final Set<String> subPaths =
      new HashSet<>(
          Set.of(
              "version",
              "uniquekey",
              "name",
              "similarity",
              "defaultsearchfield",
              "solrqueryparser",
              "zkversion"));

  static {
    subPaths.addAll(level2.keySet());
  }

  @Override
  public SolrRequestHandler getSubHandler(String subPath) {
    List<String> parts = StrUtils.splitSmart(subPath, '/', true);
    String prefix = parts.get(0);
    if (subPaths.contains(prefix)) return this;

    if (managedResourceRequestHandler != null) return managedResourceRequestHandler;

    return null;
  }

  @Override
  public String getDescription() {
    return "CRUD operations over the Solr schema";
  }

  @Override
  public Category getCategory() {
    return Category.ADMIN;
  }

  @Override
  public void initializeMetrics(SolrMetricsContext parentContext, Attributes attributes) {
    // Store parent context so we can use it in inform() to initialize sub-handlers as siblings
    this.parentMetricsContext = parentContext;
    super.initializeMetrics(parentContext, attributes);
  }

  @Override
  public void inform(SolrCore core) {
    isImmutableConfigSet = SolrConfigHandler.getImmutable(core);
    // Only create and initialize the sub-handler if we haven't already
    if (managedResourceRequestHandler == null) {
      this.managedResourceRequestHandler = new ManagedResourceRequestHandler(core.getRestManager());
      // Initialize metrics for the sub-handler as a sibling (using parent context)
      // This matches the pattern used in InfoHandler
      // parentMetricsContext should have been set by initializeMetrics() which is called before
      // inform()
      if (parentMetricsContext != null) {
        managedResourceRequestHandler.initializeMetrics(parentMetricsContext, Attributes.empty());
        getSolrMetricsContext().registerCloseable(managedResourceRequestHandler);
      }
    }
  }

  @Override
  public Collection<Api> getApis() {
    return Collections.EMPTY_LIST;
  }

  @Override
  public Collection<Class<? extends JerseyResource>> getJerseyResources() {
    return List.of(GetSchema.class, GetSchemaField.class, UpdateSchema.class);
  }

  @Override
  public Boolean registerV2() {
    return Boolean.TRUE;
  }

  private class ManagedResourceRequestHandler extends RequestHandlerBase
      implements PermissionNameProvider {

    private final RestManager restManager;

    private ManagedResourceRequestHandler(RestManager restManager) {
      this.restManager = restManager;
    }

    @Override
    public void handleRequestBody(SolrQueryRequest req, SolrQueryResponse rsp) {
      RestManager.ManagedEndpoint me = new RestManager.ManagedEndpoint(restManager);
      me.doInit(req, rsp);
      me.delegateRequestToManagedResource();
    }

    @Override
    public Name getPermissionName(AuthorizationContext ctx) {
      return SchemaHandler.this.getPermissionName(ctx);
    }

    @Override
    public String getName() {
      return null;
    }

    @Override
    public String getDescription() {
      return null;
    }
  }
}
