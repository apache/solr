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
import java.util.List;
import java.util.Map;
import org.apache.solr.api.JerseyResource;
import org.apache.solr.client.api.endpoint.DebugDumpApi;
import org.apache.solr.client.api.model.DebugDumpResponse;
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
  @SuppressWarnings(
      "ReferenceEquality") // The registrations must refer to the same handler instance.
  public DebugDumpResponse dumpRequest() throws IOException {
    final var handlers = solrCore.getRequestHandlers();
    final var handler = handlers.getJaxrsRegistry().get(DebugDump.class);
    // A normalized v1 name can displace the implicit handler after Jersey registration.
    // Inspect the holder without loading a lazy replacement. A v2-only handler has no v1 entry.
    final var v1 = handlers.getRegistry().get("/debug/dump");
    if (!(handler instanceof DumpRequestHandler dumpHandler)
        || (v1 != null && v1.getInstance().orElse(null) != dumpHandler)) {
      throw new SolrException(SolrException.ErrorCode.NOT_FOUND, "Debug dump handler unavailable");
    }
    dumpHandler.applyConfiguredParams(solrQueryRequest);
    final var response = instantiateJerseyResponse(DebugDumpResponse.class);
    final var pathTemplateValues = new LinkedHashMap<>(solrQueryRequest.getPathTemplateValues());
    containerRequestContext
        .getUriInfo()
        .getPathParameters()
        .forEach((name, values) -> pathTemplateValues.put(name, values.getFirst()));
    collectRequestValues(
        solrQueryRequest,
        dumpHandler.getInitArgs(),
        response,
        false,
        pathTemplateValues,
        "includeDefaults",
        "includeInitArgs");
    if (solrQueryRequest.getContentStreams() != null) {
      response.streams = new ArrayList<>();
      for (ContentStream content : solrQueryRequest.getContentStreams()) {
        var stream = new DebugDumpResponse.ContentStreamInfo();
        stream.name = content.getName();
        stream.sourceInfo = content.getSourceInfo();
        stream.size = content.getSize();
        stream.contentType = content.getContentType();
        stream.stream = StrUtils.stringFromReader(content.getReader());
        response.streams.add(stream);
      }
    }
    response.context = simpleContextEntries(solrQueryRequest.getContext());
    return response;
  }

  @Override
  @PermissionName(ALL)
  public DebugDumpResponse dumpRequestWithBody(InputStream requestBody) throws IOException {
    // The request handler reads the content stream attached to solrQueryRequest.
    return dumpRequest();
  }

  /** Legacy dump handlers append entries named by {@code param} even when already present. */
  public static void invokeWithV1Params(
      SolrQueryRequest req, SolrQueryResponse rsp, NamedList<?> initArgs) throws IOException {
    var response = new DebugDumpResponse();
    collectRequestValues(
        req, initArgs, response, true, req.getPathTemplateValues(), "getdefaults", "initArgs");

    // Keep the legacy order and include requested entries even when their value is null.
    rsp.add("params", response.params);
    if (response.urlTemplateValues != null) {
      rsp.add("urlTemplateValues", response.urlTemplateValues);
    }
    if (req.getParams().getBool("getdefaults", false)) {
      rsp.add("getdefaults", response.defaults);
    }
    if (req.getParams().getBool("initArgs", false)) rsp.add("initArgs", response.initArgs);
    if (req.getContentStreams() != null) {
      List<NamedList<Object>> streams = new ArrayList<>();
      for (ContentStream content : req.getContentStreams()) {
        var stream = new SimpleOrderedMap<Object>();
        stream.add(NAME, content.getName());
        stream.add("sourceInfo", content.getSourceInfo());
        stream.add("size", content.getSize());
        stream.add("contentType", content.getContentType());
        stream.add("stream", StrUtils.stringFromReader(content.getReader()));
        streams.add(stream);
      }
      rsp.add("streams", streams);
    }
    rsp.add("context", req.getContext());
  }

  /** Keeps the context entries a client can rely on; internal objects are left out. */
  private static Map<String, Object> simpleContextEntries(Map<Object, Object> context) {
    Map<String, Object> entries = new LinkedHashMap<>();
    context.forEach(
        (key, value) -> {
          if (key instanceof String name) {
            if (value instanceof String || value instanceof Number || value instanceof Boolean) {
              entries.put(name, value);
            } else if (value instanceof Enum<?> e) {
              entries.put(name, e.name());
            }
          }
        });
    return entries;
  }

  private static void collectRequestValues(
      SolrQueryRequest req,
      NamedList<?> initArgs,
      DebugDumpResponse response,
      boolean includeDuplicateParams,
      Map<String, String> pathTemplateValues,
      String defaultsParam,
      String initArgsParam) {
    final var params = new SimpleOrderedMap<Object>(req.getParams());
    response.params = params;
    String[] parts = req.getParams().getParams("urlTemplateValues");
    if (parts != null && parts.length > 0) {
      response.urlTemplateValues = new LinkedHashMap<>();
      for (String part : parts) {
        response.urlTemplateValues.put(part, pathTemplateValues.get(part));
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

    if (req.getParams().getBool(defaultsParam, false)) {
      response.defaults = initArgs.get(PluginInfo.DEFAULTS);
    }

    if (req.getParams().getBool(initArgsParam, false)) {
      response.initArgs = initArgs;
    }
  }
}
