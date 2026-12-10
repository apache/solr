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

import static org.apache.solr.client.api.util.Constants.JAVABIN_CONTENT_TYPE_V2;

import com.fasterxml.jackson.core.JsonProcessingException;
import jakarta.inject.Inject;
import jakarta.ws.rs.core.Context;
import jakarta.ws.rs.core.HttpHeaders;
import jakarta.ws.rs.core.MediaType;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collection;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.lucene.index.IndexableField;
import org.apache.lucene.search.TotalHits;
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
import org.apache.solr.common.params.CommonParams;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.common.params.SolrParams;
import org.apache.solr.core.SolrCore;
import org.apache.solr.handler.RealTimeGetHandler;
import org.apache.solr.jersey.PermissionName;
import org.apache.solr.jersey.SolrJacksonMapper;
import org.apache.solr.request.SolrQueryRequest;
import org.apache.solr.request.SolrRequestHandler;
import org.apache.solr.response.ResultContext;
import org.apache.solr.response.SolrQueryResponse;
import org.apache.solr.response.transform.DocTransformer;
import org.apache.solr.schema.IndexSchema;
import org.apache.solr.schema.SchemaField;
import org.apache.solr.search.DocList;
import org.apache.solr.search.ReturnFields;
import org.apache.solr.security.PermissionNameProvider;

/**
 * V2 APIs for fetching the latest, possibly uncommitted, version of documents by id.
 *
 * <p>Delegates to the core's {@link RealTimeGetHandler} registered at {@code /get}, and converts
 * its results into typed v2 responses.
 *
 * <p>Unlike most v2 APIs, this delegates to the v1 handler rather than the reverse: the logic lives
 * in {@code RealTimeGetComponent}, the handler's components are configurable in solrconfig, and
 * {@code /get} also serves internal requests (distributed lookups, and version and fingerprint
 * checks during recovery) that don't fit these typed responses.
 */
public class RealTimeGetAPI extends JerseyResource implements RealTimeGetApi {

  private static final String RTG_HANDLER_PATH = "/get";

  /**
   * RTG params for internal use (e.g. by SolrCloud recovery), only supported by v1 {@code /get}.
   */
  private static final List<String> UNSUPPORTED_PARAMS =
      List.of(
          "getInputDocument",
          "getVersions",
          "getFingerprint",
          "getUpdates",
          "checkCanHandleVersionRanges");

  @Context private HttpHeaders httpHeaders;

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
    final var params = requestParams();
    params.remove("ids");
    params.set("id", id);
    final DocumentConverter converter = handle(params);

    if (!(solrQueryResponse.getValues().get("doc") instanceof SolrDocument doc)) {
      throw new SolrException(ErrorCode.NOT_FOUND, "No document found with id: " + id);
    }
    response.document = converter.toMap(doc, solrQueryResponse.getReturnFields());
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
    final var params = requestParams();
    params.remove("id");
    final DocumentConverter converter = handle(params);

    response.documents = new ArrayList<>();
    if (solrQueryResponse.getValues().get("response") instanceof SolrDocumentList docs) {
      response.numFound = docs.getNumFound();
      for (SolrDocument doc : docs) {
        response.documents.add(converter.toMap(doc, solrQueryResponse.getReturnFields()));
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

  /** Copies the request's params, rejecting the RTG params that the v2 API doesn't support. */
  private ModifiableSolrParams requestParams() {
    final var params = new ModifiableSolrParams(solrQueryRequest.getParams());
    for (String name : UNSUPPORTED_PARAMS) {
      if (params.get(name) != null) {
        throw new SolrException(
            ErrorCode.BAD_REQUEST, "Parameter '" + name + "' is not supported by this API");
      }
    }
    return params;
  }

  /**
   * Runs the RTG handler with {@code params} plus the handler's configured params, then restores
   * the request's original params, and returns a converter for the handler's documents.
   *
   * <p>While the handler runs, {@code wt} is set to the response format, since transformers such as
   * {@code [json]} and {@code [geo]} choose their output based on it. It is removed afterwards so
   * that it doesn't override the client's {@code Accept} header.
   */
  private DocumentConverter handle(ModifiableSolrParams params) throws Exception {
    final RealTimeGetHandler handler = getHandler();
    final SolrParams originalParams = solrQueryRequest.getParams();
    final String format = responseFormat(originalParams);
    params.set(CommonParams.WT, format);
    solrQueryRequest.setParams(params);
    try {
      handler.applyConfiguredParams(solrQueryRequest);
      handler.handleRequestBody(solrQueryRequest, solrQueryResponse);
    } finally {
      solrQueryRequest.setParams(originalParams);
    }

    final ReturnFields returnFields = solrQueryResponse.getReturnFields();
    final DocTransformer transformer = returnFields.getTransformer();
    // Raw fields (e.g. fl=meta:[json]) hold serialized JSON, embedded as-is in JSON responses only
    final Collection<String> rawFields =
        transformer == null || !"json".equals(format) ? Set.of() : transformer.getRawFields();
    return new DocumentConverter(solrQueryRequest.getSchema(), returnFields, rawFields);
  }

  /** The response format: {@code wt} if given, else from the {@code Accept} header, else JSON. */
  private String responseFormat(SolrParams params) {
    final String wt = params.get(CommonParams.WT);
    if (wt != null) {
      return wt;
    }
    if (httpHeaders != null) {
      for (MediaType type : httpHeaders.getAcceptableMediaTypes()) {
        if (type.isCompatible(MediaType.APPLICATION_JSON_TYPE)) {
          return "json";
        }
        if (type.isCompatible(MediaType.APPLICATION_XML_TYPE)
            || type.isCompatible(MediaType.TEXT_XML_TYPE)) {
          return "xml";
        }
        if (JAVABIN_CONTENT_TYPE_V2.equals(type.getType() + "/" + type.getSubtype())) {
          return "javabin";
        }
      }
    }
    return "json";
  }

  /**
   * Converts RTG documents into maps that Jackson serializes the same way the v1 JSON response
   * writer does.
   */
  private record DocumentConverter(
      IndexSchema schema, ReturnFields returnFields, Collection<String> rawFields) {

    /**
     * Converts a document to a map, keeping only the fields selected by {@code fields} (all fields
     * if {@code null}).
     */
    @SuppressWarnings("ReferenceEquality") // identity, as in TextResponseWriter.shouldWriteRaw
    Map<String, Object> toMap(SolrDocument doc, ReturnFields fields) {
      final var map = new LinkedHashMap<String, Object>();
      for (Map.Entry<String, Object> entry : doc) {
        final String name = entry.getKey();
        if (fields == null || fields.returnsField(name)) {
          final Object value = toJsonValue(entry.getValue(), fields);
          // As in v1, raw fields apply only to the top-level documents' own fields
          final boolean raw = fields == returnFields && rawFields.contains(name);
          map.put(name, raw ? parseRaw(value) : value);
        }
      }
      if (doc.hasChildDocuments()) {
        final List<Object> children = new ArrayList<>();
        for (SolrDocument child : doc.getChildDocuments()) {
          children.add(toMap(child, null));
        }
        map.put("_childDocuments_", children);
      }
      return map;
    }

    /**
     * Converts a field value: Lucene fields via their schema type, dates as ISO-8601 strings and
     * binary values as Base64.
     */
    private Object toJsonValue(Object value, ReturnFields fields) {
      if (value instanceof IndexableField field) {
        final SchemaField schemaField = schema.getFieldOrNull(field.name());
        return schemaField == null
            ? field.stringValue()
            : toJsonValue(schemaField.getType().toObject(field), fields);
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
      if (value instanceof ResultContext results) {
        final DocList docList = results.getDocList();
        final List<Object> docs = new ArrayList<>();
        results
            .getProcessedDocuments()
            .forEachRemaining(doc -> docs.add(toMap(doc, results.getReturnFields())));
        return toDocumentList(
            docList.matches(),
            docList.offset(),
            results.wantsScores() ? docList.maxScore() : null,
            docList.hitCountRelation() == TotalHits.Relation.EQUAL_TO,
            docs);
      }
      if (value instanceof SolrDocumentList docList) {
        final List<Object> docs = new ArrayList<>(docList.size());
        for (SolrDocument doc : docList) {
          docs.add(toMap(doc, null));
        }
        return toDocumentList(
            docList.getNumFound(),
            docList.getStart(),
            docList.getMaxScore(),
            docList.getNumFoundExact(),
            docs);
      }
      if (value instanceof SolrDocument child) {
        return toMap(child, fields);
      }
      if (value instanceof Collection<?> values) {
        final List<Object> converted = new ArrayList<>(values.size());
        for (Object item : values) {
          converted.add(toJsonValue(item, fields));
        }
        return converted;
      }
      return value;
    }

    /**
     * Parses the serialized JSON of a raw field (each value, if multi-valued). A value that isn't
     * valid JSON is returned unchanged.
     */
    private static Object parseRaw(Object value) {
      if (value instanceof List<?> values) {
        final List<Object> parsed = new ArrayList<>(values.size());
        for (Object item : values) {
          parsed.add(parseRaw(item));
        }
        return parsed;
      }
      if (value instanceof String json) {
        try {
          return SolrJacksonMapper.getObjectMapper().readValue(json, Object.class);
        } catch (JsonProcessingException e) {
          return value;
        }
      }
      return value;
    }

    /** A document list in the shape the v1 JSON response writer uses. */
    private static Map<String, Object> toDocumentList(
        long numFound, long start, Float maxScore, Boolean numFoundExact, List<Object> docs) {
      final var map = new LinkedHashMap<String, Object>();
      map.put("numFound", numFound);
      map.put("start", start);
      if (maxScore != null) {
        map.put("maxScore", maxScore);
      }
      if (numFoundExact != null) {
        map.put("numFoundExact", numFoundExact);
      }
      map.put("docs", docs);
      return map;
    }

    private static String toBase64(ByteBuffer buffer) {
      final byte[] bytes = new byte[buffer.remaining()];
      buffer.duplicate().get(bytes);
      return Base64.getEncoder().encodeToString(bytes);
    }
  }
}
