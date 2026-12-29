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

import static org.apache.solr.common.params.CommonParams.NAME;
import static org.apache.solr.security.PermissionNameProvider.Name.ALL;

import jakarta.inject.Inject;
import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.BiConsumer;
import org.apache.solr.api.JerseyResource;
import org.apache.solr.client.api.endpoint.DebugDumpApi;
import org.apache.solr.client.api.model.FlexibleSolrJerseyResponse;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.util.NamedList;
import org.apache.solr.common.util.SimpleOrderedMap;
import org.apache.solr.common.util.StrUtils;
import org.apache.solr.core.PluginInfo;
import org.apache.solr.core.SolrCore;
import org.apache.solr.handler.DumpRequestHandler;
import org.apache.solr.jersey.PermissionName;
import org.apache.solr.request.SolrQueryRequest;
import org.apache.solr.response.SolrQueryResponse;
import org.apache.solr.util.ContentStream;

/** Echoes the request using the configured debug dump handler's parameters. */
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
  public FlexibleSolrJerseyResponse dumpRequest() throws IOException {
    final var handler = solrCore.getRequestHandlers().getJaxrsRegistry().get(DebugDump.class);
    if (!(handler instanceof DumpRequestHandler dumpHandler)) {
      throw new SolrException(SolrException.ErrorCode.NOT_FOUND, "Debug dump handler unavailable");
    }
    dumpHandler.applyConfiguredParams(solrQueryRequest);
    final var response = instantiateJerseyResponse(FlexibleSolrJerseyResponse.class);
    final var pathTemplateValues = new LinkedHashMap<>(solrQueryRequest.getPathTemplateValues());
    containerRequestContext
        .getUriInfo()
        .getPathParameters()
        .forEach((name, values) -> pathTemplateValues.put(name, values.getFirst()));
    collectRequestValues(
        solrQueryRequest,
        dumpHandler.getInitArgs(),
        response::setUnknownProperty,
        false,
        pathTemplateValues);
    return response;
  }

  @Override
  @PermissionName(ALL)
  public FlexibleSolrJerseyResponse dumpPostRequest(InputStream requestBody) throws IOException {
    // The request handler reads the content stream attached to solrQueryRequest.
    return dumpRequest();
  }

  @Override
  @PermissionName(ALL)
  public FlexibleSolrJerseyResponse dumpPutRequest(InputStream requestBody) throws IOException {
    return dumpRequest();
  }

  /** Legacy dump handlers append entries named by {@code param} even when already present. */
  public static void invokeWithV1Params(
      SolrQueryRequest req, SolrQueryResponse rsp, NamedList<?> initArgs) throws IOException {
    collectRequestValues(req, initArgs, rsp::add, true, req.getPathTemplateValues());
  }

  private static void collectRequestValues(
      SolrQueryRequest req,
      NamedList<?> initArgs,
      BiConsumer<String, Object> add,
      boolean includeDuplicateParams,
      Map<String, String> pathTemplateValues)
      throws IOException {
    final var params = new SimpleOrderedMap<Object>(req.getParams());
    add.accept("params", params);
    String[] parts = req.getParams().getParams("urlTemplateValues");
    if (parts != null && parts.length > 0) {
      Map<String, String> map = new LinkedHashMap<>();
      add.accept("urlTemplateValues", map);
      for (String part : parts) {
        map.put(part, pathTemplateValues.get(part));
      }
    }

    String[] returnParams = req.getParams().getParams("param");
    if (returnParams != null) {
      for (String returnParam : returnParams) {
        if (!includeDuplicateParams && params.containsKey(returnParam)) continue;
        String[] vals = req.getParams().getParams(returnParam);
        if (vals != null) {
          params.add(returnParam, vals.length == 1 ? vals[0] : vals);
        }
      }
    }

    if (req.getParams().getBool("getdefaults", false)) {
      add.accept("getdefaults", initArgs.get(PluginInfo.DEFAULTS));
    }

    if (req.getParams().getBool("initArgs", false)) {
      add.accept("initArgs", initArgs);
    }

    if (req.getContentStreams() != null) {
      ArrayList<NamedList<Object>> streams = new ArrayList<>();
      for (ContentStream content : req.getContentStreams()) {
        NamedList<Object> stream = new SimpleOrderedMap<>();
        stream.add(NAME, content.getName());
        stream.add("sourceInfo", content.getSourceInfo());
        stream.add("size", content.getSize());
        stream.add("contentType", content.getContentType());
        stream.add("stream", StrUtils.stringFromReader(content.getReader()));
        streams.add(stream);
      }
      add.accept("streams", streams);
    }

    add.accept("context", req.getContext());
  }
}
