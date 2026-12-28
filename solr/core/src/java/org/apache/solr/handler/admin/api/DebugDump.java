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

import static org.apache.solr.security.PermissionNameProvider.Name.ALL;

import jakarta.inject.Inject;
import java.io.InputStream;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.solr.api.JerseyResource;
import org.apache.solr.client.api.endpoint.DebugDumpApi;
import org.apache.solr.client.api.model.DebugDumpResponse;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.util.NamedList;
import org.apache.solr.core.SolrCore;
import org.apache.solr.handler.DumpRequestHandler;
import org.apache.solr.jersey.PermissionName;
import org.apache.solr.request.SolrQueryRequest;

/**
 * V2 API for dumping a request's parameters and context.
 *
 * <p>This API (GET /v2/cores/{coreName}/debug/dump) reuses {@link DumpRequestHandler} to collect
 * request information.
 */
public class DebugDump extends JerseyResource implements DebugDumpApi {

  private final SolrCore solrCore;
  private final SolrQueryRequest solrQueryRequest;

  @Inject
  public DebugDump(SolrCore solrCore, SolrQueryRequest solrQueryRequest) {
    this.solrCore = solrCore;
    this.solrQueryRequest = solrQueryRequest;
  }

  @Override
  @PermissionName(ALL)
  public DebugDumpResponse dumpRequest() throws Exception {
    final var handler = solrCore.getRequestHandler("/debug/dump");
    if (!(handler instanceof DumpRequestHandler dumpHandler)) {
      throw new SolrException(SolrException.ErrorCode.NOT_FOUND, "Debug dump handler unavailable");
    }
    dumpHandler.applyConfiguredParams(solrQueryRequest);
    final var response = instantiateJerseyResponse(DebugDumpResponse.class);
    dumpHandler
        .dumpRequestValues(solrQueryRequest)
        .forEach((name, value) -> response.values.put(name, convertValue(value)));
    return response;
  }

  @Override
  @PermissionName(ALL)
  public DebugDumpResponse dumpPostRequest(InputStream requestBody) throws Exception {
    // The request handler reads the content stream attached to solrQueryRequest.
    return dumpRequest();
  }

  @Override
  @PermissionName(ALL)
  public DebugDumpResponse dumpPutRequest(InputStream requestBody) throws Exception {
    return dumpRequest();
  }

  private static Object convertValue(Object value) {
    if (value instanceof NamedList<?> namedList) {
      final Map<String, Object> map = new LinkedHashMap<>();
      namedList.forEach((name, v) -> map.put(name, convertValue(v)));
      return map;
    }
    if (value instanceof List<?> list) {
      return list.stream().map(DebugDump::convertValue).toList();
    }
    return value;
  }
}
