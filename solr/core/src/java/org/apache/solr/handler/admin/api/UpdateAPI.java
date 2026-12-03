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

import static org.apache.solr.client.solrj.SolrRequest.METHOD.POST;
import static org.apache.solr.common.params.CommonParams.PATH;
import static org.apache.solr.security.PermissionNameProvider.Name.UPDATE_PERM;

import java.util.Set;
import org.apache.solr.api.EndPoint;
import org.apache.solr.common.params.UpdateParams;
import org.apache.solr.handler.UpdateRequestHandler;
import org.apache.solr.handler.loader.JsonLoader;
import org.apache.solr.handler.loader.NDJsonLoader;
import org.apache.solr.request.SolrQueryRequest;
import org.apache.solr.response.SolrQueryResponse;
import org.apache.solr.util.ContentStream;

/**
 * All v2 APIs that share a prefix of /update
 *
 * <p>Most of these v2 APIs are implemented as pure "pass-throughs" to the v1 code paths, but there
 * are a few exceptions: /update and /update/json are both rewritten to /update/json/docs, unless
 * /update is given newline delimited JSON, in which case it is rewritten to /update/ndjson, or JSON
 * update commands ({@link JsonLoader#COMMANDS_CONTENT_TYPE}), rewritten to /update/json.
 */
public class UpdateAPI {
  private final UpdateRequestHandler updateRequestHandler;

  public UpdateAPI(UpdateRequestHandler updateRequestHandler) {
    this.updateRequestHandler = updateRequestHandler;
  }

  @EndPoint(method = POST, path = "/update", permission = UPDATE_PERM)
  public void update(SolrQueryRequest req, SolrQueryResponse rsp) throws Exception {
    String path = UpdateRequestHandler.DOC_PATH;
    if (allStreamsMatch(req, NDJsonLoader.CONTENT_TYPES)) {
      path = UpdateRequestHandler.NDJSON_PATH;
    } else if (allStreamsMatch(req, Set.of(JsonLoader.COMMANDS_CONTENT_TYPE))) {
      path = UpdateRequestHandler.JSON_PATH;
    }
    req.getContext().put(PATH, path);
    updateRequestHandler.handleRequest(req, rsp);
  }

  @EndPoint(method = POST, path = "/update/ndjson", permission = UPDATE_PERM)
  public void updateNdJson(SolrQueryRequest req, SolrQueryResponse rsp) throws Exception {
    updateRequestHandler.handleRequest(req, rsp);
  }

  @EndPoint(method = POST, path = "/update/xml", permission = UPDATE_PERM)
  public void updateXml(SolrQueryRequest req, SolrQueryResponse rsp) throws Exception {
    updateRequestHandler.handleRequest(req, rsp);
  }

  @EndPoint(method = POST, path = "/update/csv", permission = UPDATE_PERM)
  public void updateCsv(SolrQueryRequest req, SolrQueryResponse rsp) throws Exception {
    updateRequestHandler.handleRequest(req, rsp);
  }

  @EndPoint(method = POST, path = "/update/json", permission = UPDATE_PERM)
  public void updateJson(SolrQueryRequest req, SolrQueryResponse rsp) throws Exception {
    req.getContext().put(PATH, "/update/json/docs");
    updateRequestHandler.handleRequest(req, rsp);
  }

  @EndPoint(method = POST, path = "/update/bin", permission = UPDATE_PERM)
  public void updateJavabin(SolrQueryRequest req, SolrQueryResponse rsp) throws Exception {
    updateRequestHandler.handleRequest(req, rsp);
  }

  /**
   * Whether every content stream of this request has one of the given content types. The rewritten
   * path applies to every stream, so anything else keeps the historic {@code /update/json/docs}
   * behavior.
   */
  private static boolean allStreamsMatch(SolrQueryRequest req, Set<String> contentTypes) {
    String assumed = req.getParams().get(UpdateParams.ASSUME_CONTENT_TYPE);
    if (assumed != null) {
      return hasContentType(assumed, contentTypes);
    }
    Iterable<ContentStream> streams = req.getContentStreams();
    if (streams == null || !streams.iterator().hasNext()) {
      // no content: keep the /update/json/docs default
      return false;
    }
    for (ContentStream stream : streams) {
      if (!hasContentType(stream.getContentType(), contentTypes)) {
        return false;
      }
    }
    return true;
  }

  private static boolean hasContentType(String contentType, Set<String> contentTypes) {
    return contentType != null
        && contentTypes.contains(UpdateRequestHandler.baseContentType(contentType));
  }
}
