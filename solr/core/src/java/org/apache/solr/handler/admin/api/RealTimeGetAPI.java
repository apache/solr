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

import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.PrettyPrinter;
import com.fasterxml.jackson.databind.SerializerProvider;
import com.fasterxml.jackson.databind.annotation.JsonSerialize;
import com.fasterxml.jackson.databind.ser.std.StdSerializer;
import jakarta.inject.Inject;
import jakarta.ws.rs.core.Context;
import jakarta.ws.rs.core.HttpHeaders;
import jakarta.ws.rs.core.MediaType;
import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import org.apache.solr.api.JerseyResource;
import org.apache.solr.client.api.endpoint.RealTimeGetApi;
import org.apache.solr.client.api.model.GetDocumentResponse;
import org.apache.solr.client.api.model.ListDocumentsResponse;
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
import org.apache.solr.response.JacksonJsonWriter;
import org.apache.solr.response.SolrQueryResponse;
import org.apache.solr.security.PermissionNameProvider;

/**
 * V2 APIs for fetching the latest, possibly uncommitted, version of documents by id.
 *
 * <p>Delegates to the core's {@link RealTimeGetHandler} registered at {@code /get}, and returns its
 * documents as {@link RtgDocument}s, which are written by the same response writers as v1.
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
    handle(params);

    if (!(solrQueryResponse.getValues().get("doc") instanceof SolrDocument doc)) {
      throw new SolrException(ErrorCode.NOT_FOUND, "No document found with id: " + id);
    }
    response.document = new RtgDocument(doc, solrQueryRequest, solrQueryResponse);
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
    handle(params);

    response.documents = new ArrayList<>();
    if (solrQueryResponse.getValues().get("response") instanceof SolrDocumentList docs) {
      response.numFound = docs.getNumFound();
      for (SolrDocument doc : docs) {
        response.documents.add(new RtgDocument(doc, solrQueryRequest, solrQueryResponse));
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
   * the request's original params.
   *
   * <p>While the handler runs, {@code wt} is set to the response format, since transformers such as
   * {@code [json]} and {@code [geo]} choose their output based on it. It is removed afterwards so
   * that it doesn't override the client's {@code Accept} header.
   */
  private void handle(ModifiableSolrParams params) throws Exception {
    final RealTimeGetHandler handler = getHandler();
    final SolrParams originalParams = solrQueryRequest.getParams();
    params.set(CommonParams.WT, responseFormat(originalParams));
    solrQueryRequest.setParams(params);
    try {
      handler.applyConfiguredParams(solrQueryRequest);
      handler.handleRequestBody(solrQueryRequest, solrQueryResponse);
    } finally {
      solrQueryRequest.setParams(originalParams);
    }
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
   * A document from the RTG handler, serialized as JSON by Solr's own JSON response writer so that
   * v2 output matches v1 {@code /get}.
   *
   * <p>Other formats need no special handling: their v2 writers are Solr's response writers, which
   * render it as any {@link SolrDocument}.
   */
  @JsonSerialize(using = V1JsonSerializer.class)
  static class RtgDocument extends SolrDocument {
    private final transient SolrQueryRequest req;
    private final transient SolrQueryResponse rsp;

    RtgDocument(SolrDocument doc, SolrQueryRequest req, SolrQueryResponse rsp) {
      super(new LinkedHashMap<>(doc));
      if (doc.hasChildDocuments()) {
        addChildDocuments(doc.getChildDocuments());
      }
      this.req = req;
      this.rsp = rsp;
    }
  }

  /** Writes an {@link RtgDocument} with {@link JacksonJsonWriter}, the v1 {@code json} writer. */
  static class V1JsonSerializer extends StdSerializer<RtgDocument> {
    V1JsonSerializer() {
      super(RtgDocument.class);
    }

    @Override
    public void serialize(RtgDocument doc, JsonGenerator gen, SerializerProvider provider)
        throws IOException {
      // The writer replaces the generator's pretty printer unless indent=false; keep the response's
      final PrettyPrinter prettyPrinter = gen.getPrettyPrinter();
      final var writer = new Writer(doc.req, doc.rsp, gen);
      gen.setPrettyPrinter(prettyPrinter);
      writer.writeSolrDocument(null, doc, doc.rsp.getReturnFields(), 0);
    }
  }

  /**
   * Writes a raw field value (e.g. from {@code [json]}) as a string when it isn't valid JSON, so
   * that the response stays valid; v1 writes it as-is.
   */
  private static class Writer extends JacksonJsonWriter.WriterImpl {
    Writer(SolrQueryRequest req, SolrQueryResponse rsp, JsonGenerator gen) {
      super(req, rsp, gen);
    }

    @Override
    public void writeStrRaw(String name, String val) throws IOException {
      try {
        gen.writeTree(SolrJacksonMapper.getObjectMapper().readTree(val));
      } catch (JsonProcessingException e) {
        gen.writeString(val);
      }
    }
  }
}
