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
import jakarta.ws.rs.core.StreamingOutput;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import org.apache.solr.api.JerseyResource;
import org.apache.solr.client.api.endpoint.SqlApi;
import org.apache.solr.client.api.model.SqlQueryRequestBody;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.SolrException.ErrorCode;
import org.apache.solr.common.params.CommonParams;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.common.util.IOUtils;
import org.apache.solr.core.SolrCore;
import org.apache.solr.handler.RequestHandlerBase;
import org.apache.solr.jersey.PermissionName;
import org.apache.solr.request.SolrQueryRequest;
import org.apache.solr.request.SolrQueryRequestBase;
import org.apache.solr.request.SolrRequestHandler;
import org.apache.solr.response.QueryResponseWriter;
import org.apache.solr.response.SolrQueryResponse;
import org.apache.solr.security.PermissionNameProvider;
import org.apache.solr.util.ContentStreamBase;

/**
 * V2 APIs for running SQL queries.
 *
 * <p>Delegates to the core's handler at {@code /sql}, which lives in the {@code sql} module and is
 * loaded lazily, so this resource is registered for every core rather than by the handler. The
 * response is written by the v1 {@code json} writer, so it matches v1 {@code /sql}.
 *
 * <p>Solr SQL is read-only, so this requires only {@code READ_PERM}: there is no DDL parser ({@code
 * calcite-server} is not shipped), and Solr's tables are not modifiable, so INSERT, UPDATE, DELETE
 * and MERGE fail to plan.
 */
public class SqlAPI extends JerseyResource implements SqlApi {

  private static final String SQL_HANDLER_PATH = "/sql";

  private final SolrCore solrCore;
  private final SolrQueryRequest solrQueryRequest;
  private final SolrQueryResponse solrQueryResponse;

  @Inject
  public SqlAPI(
      SolrCore solrCore, SolrQueryRequest solrQueryRequest, SolrQueryResponse solrQueryResponse) {
    this.solrCore = solrCore;
    this.solrQueryRequest = solrQueryRequest;
    this.solrQueryResponse = solrQueryResponse;
  }

  @Override
  @PermissionName(PermissionNameProvider.Name.READ_PERM)
  public StreamingOutput querySql(SqlQueryRequestBody requestBody) throws Exception {
    if (requestBody == null) {
      throw new SolrException(ErrorCode.BAD_REQUEST, "Missing required request body");
    }
    return query(
        requestBody.stmt,
        requestBody.aggregationMode,
        requestBody.numWorkers,
        requestBody.includeMetadata);
  }

  @Override
  @PermissionName(PermissionNameProvider.Name.READ_PERM)
  public StreamingOutput querySqlStatement(
      InputStream body,
      String contentType,
      String aggregationMode,
      Integer numWorkers,
      Boolean includeMetadata)
      throws Exception {
    return query(readStatement(body, contentType), aggregationMode, numWorkers, includeMetadata);
  }

  /** Reads the statement, up to {@code formdataUploadLimitInKB}. */
  private String readStatement(InputStream body, String contentType) throws IOException {
    int limitKB = solrCore.getSolrConfig().getFormUploadLimitKB();
    int limit = (int) Math.min(limitKB * 1024L, Integer.MAX_VALUE - 8);
    byte[] bytes = body.readNBytes(limit + 1);
    if (bytes.length > limit) {
      throw new SolrException(
          ErrorCode.BAD_REQUEST,
          "SQL statement body exceeds formdataUploadLimitInKB (" + limitKB + ")");
    }
    String charset = ContentStreamBase.getCharsetFromContentType(contentType);
    return new String(
        bytes, charset == null ? StandardCharsets.UTF_8 : IOUtils.charsetForName(charset));
  }

  private StreamingOutput query(
      String stmt, String aggregationMode, Integer numWorkers, Boolean includeMetadata)
      throws Exception {
    if (!solrCore.getCoreContainer().isZooKeeperAware()) {
      throw new SolrException(ErrorCode.BAD_REQUEST, "SQL queries are only supported in SolrCloud");
    }
    if (stmt == null || stmt.isBlank()) {
      throw new SolrException(ErrorCode.BAD_REQUEST, "Missing required parameter: stmt");
    }
    final var params = new ModifiableSolrParams(solrQueryRequest.getParams());
    params.set("stmt", stmt);
    setIfNotNull(params, "aggregationMode", aggregationMode);
    setIfNotNull(params, "numWorkers", numWorkers);
    setIfNotNull(params, "includeMetadata", includeMetadata);
    params.set(CommonParams.WT, CommonParams.JSON);
    solrQueryRequest.setParams(params);
    // The body was read into the arguments above; don't let the handler read it again
    if (solrQueryRequest instanceof SolrQueryRequestBase requestBase) {
      requestBase.setContentStreams(null);
    }

    final SolrRequestHandler handler = solrCore.getRequestHandler(SQL_HANDLER_PATH);
    if (handler == null) {
      throw new SolrException(
          ErrorCode.NOT_FOUND,
          "No SQL handler registered at '" + SQL_HANDLER_PATH + "' for core " + solrCore.getName());
    }
    if (handler instanceof RequestHandlerBase handlerBase) {
      handlerBase.applyConfiguredParams(solrQueryRequest);
      handlerBase.handleRequestBody(solrQueryRequest, solrQueryResponse);
    } else {
      handler.handleRequest(solrQueryRequest, solrQueryResponse);
    }
    if (solrQueryResponse.getException() != null) {
      throw solrQueryResponse.getException();
    }

    final QueryResponseWriter writer = solrCore.getQueryResponseWriter(CommonParams.JSON);
    return out -> writer.write(out, solrQueryRequest, solrQueryResponse);
  }

  private static void setIfNotNull(ModifiableSolrParams params, String name, Object value) {
    if (value != null) {
      params.set(name, value.toString());
    }
  }
}
