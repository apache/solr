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

import jakarta.inject.Inject;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collection;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.lucene.index.IndexableField;
import org.apache.lucene.util.BytesRef;
import org.apache.solr.api.JerseyResource;
import org.apache.solr.client.api.endpoint.RealTimeGetApi;
import org.apache.solr.client.api.model.GetDocumentResponse;
import org.apache.solr.client.api.model.ListDocumentsResponse;
import org.apache.solr.common.EnumFieldValue;
import org.apache.solr.common.SolrDocument;
import org.apache.solr.common.SolrDocumentList;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.SolrException.ErrorCode;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.core.SolrCore;
import org.apache.solr.handler.RealTimeGetHandler;
import org.apache.solr.jersey.PermissionName;
import org.apache.solr.request.SolrQueryRequest;
import org.apache.solr.request.SolrRequestHandler;
import org.apache.solr.response.SolrQueryResponse;
import org.apache.solr.schema.IndexSchema;
import org.apache.solr.schema.SchemaField;
import org.apache.solr.search.ReturnFields;
import org.apache.solr.security.PermissionNameProvider;

/**
 * V2 APIs for fetching the latest, possibly uncommitted, version of documents by id.
 *
 * <p>Delegates to the core's {@link RealTimeGetHandler} registered at {@code /get}, and converts
 * its results into typed v2 responses.
 */
public class RealTimeGetAPI extends JerseyResource implements RealTimeGetApi {

  private static final String RTG_HANDLER_PATH = "/get";

  private final SolrCore solrCore;
  private final SolrQueryRequest solrQueryRequest;
  private final SolrQueryResponse solrQueryResponse;

  @Inject
  public RealTimeGetAPI(
      SolrCore solrCore, SolrQueryRequest solrQueryRequest, SolrQueryResponse solrQueryResponse) {
    this.solrCore = solrCore;
    this.solrQueryRequest = solrQueryRequest;
    this.solrQueryResponse = solrQueryResponse;
  }

  /**
   * {@inheritDoc}
   *
   * <p>{@code fieldList} is read by the handler from the request's parameters; it is declared on
   * the interface for the OpenAPI spec and generated clients.
   */
  @Override
  @PermissionName(PermissionNameProvider.Name.READ_PERM)
  public GetDocumentResponse getDocument(String id, String fieldList) throws Exception {
    final var response = instantiateJerseyResponse(GetDocumentResponse.class);
    final var params = new ModifiableSolrParams(solrQueryRequest.getParams());
    params.remove("ids");
    params.set("id", id);
    solrQueryRequest.setParams(params);

    getHandler().handleRequestBody(solrQueryRequest, solrQueryResponse);

    if (!(solrQueryResponse.getValues().get("doc") instanceof SolrDocument doc)) {
      throw new SolrException(ErrorCode.NOT_FOUND, "No document found with id: " + id);
    }
    response.document =
        toMap(doc, solrQueryRequest.getSchema(), solrQueryResponse.getReturnFields());
    return response;
  }

  /**
   * {@inheritDoc}
   *
   * <p>{@code ids}, {@code fieldList} and {@code filterQueries} are read by the handler from the
   * request's parameters; they are declared on the interface for the OpenAPI spec and generated
   * clients.
   */
  @Override
  @PermissionName(PermissionNameProvider.Name.READ_PERM)
  public ListDocumentsResponse listDocuments(
      List<String> ids, String fieldList, List<String> filterQueries) throws Exception {
    if (ids == null || ids.isEmpty()) {
      throw new SolrException(ErrorCode.BAD_REQUEST, "Missing required parameter: ids");
    }
    final var response = instantiateJerseyResponse(ListDocumentsResponse.class);

    getHandler().handleRequestBody(solrQueryRequest, solrQueryResponse);

    final var schema = solrQueryRequest.getSchema();
    final var returnFields = solrQueryResponse.getReturnFields();
    response.documents = new ArrayList<>();
    if (solrQueryResponse.getValues().get("response") instanceof SolrDocumentList docs) {
      response.numFound = docs.getNumFound();
      for (SolrDocument doc : docs) {
        response.documents.add(toMap(doc, schema, returnFields));
      }
    }
    return response;
  }

  private RealTimeGetHandler getHandler() {
    final SolrRequestHandler handler = solrCore.getRequestHandler(RTG_HANDLER_PATH);
    if (handler instanceof RealTimeGetHandler rtgHandler) {
      return rtgHandler;
    }
    throw new SolrException(
        ErrorCode.SERVER_ERROR,
        "No RealTimeGetHandler registered at '"
            + RTG_HANDLER_PATH
            + "' for core "
            + solrCore.getName());
  }

  /**
   * Converts a document to a map, keeping only the fields selected by {@code returnFields} (all
   * fields if {@code null}), as the v1 JSON response writer does.
   */
  private static Map<String, Object> toMap(
      SolrDocument doc, IndexSchema schema, ReturnFields returnFields) {
    final var map = new LinkedHashMap<String, Object>();
    for (Map.Entry<String, Object> entry : doc) {
      if (returnFields == null || returnFields.returnsField(entry.getKey())) {
        map.put(entry.getKey(), toJsonValue(entry.getValue(), schema, returnFields));
      }
    }
    if (doc.hasChildDocuments()) {
      final List<Object> children = new ArrayList<>();
      for (SolrDocument child : doc.getChildDocuments()) {
        children.add(toMap(child, schema, null));
      }
      map.put("_childDocuments_", children);
    }
    return map;
  }

  /**
   * Converts a field value into a type Jackson serializes the same way the v1 JSON response writer
   * does: Lucene fields via their schema type, dates as ISO-8601 strings and binary values as
   * Base64.
   */
  private static Object toJsonValue(Object value, IndexSchema schema, ReturnFields returnFields) {
    if (value instanceof IndexableField field) {
      final SchemaField schemaField = schema.getFieldOrNull(field.name());
      return schemaField == null
          ? field.stringValue()
          : toJsonValue(schemaField.getType().toObject(field), schema, returnFields);
    }
    if (value instanceof CharSequence || value instanceof EnumFieldValue) {
      return value.toString();
    }
    if (value instanceof Date date) {
      return date.toInstant().toString();
    }
    if (value instanceof byte[] bytes) {
      return Base64.getEncoder().encodeToString(bytes);
    }
    if (value instanceof ByteBuffer buffer) {
      return toBase64(buffer);
    }
    if (value instanceof BytesRef ref) {
      return toBase64(ByteBuffer.wrap(ref.bytes, ref.offset, ref.length));
    }
    if (value instanceof SolrDocument child) {
      return toMap(child, schema, returnFields);
    }
    if (value instanceof Collection<?> values) {
      final List<Object> converted = new ArrayList<>(values.size());
      for (Object item : values) {
        converted.add(toJsonValue(item, schema, returnFields));
      }
      return converted;
    }
    return value;
  }

  private static String toBase64(ByteBuffer buffer) {
    final byte[] bytes = new byte[buffer.remaining()];
    buffer.duplicate().get(bytes);
    return Base64.getEncoder().encodeToString(bytes);
  }
}
