/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.solr.jersey;

import jakarta.annotation.Priority;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.ws.rs.Priorities;
import jakarta.ws.rs.container.ContainerRequestContext;
import jakarta.ws.rs.container.ContainerRequestFilter;
import jakarta.ws.rs.container.ResourceInfo;
import jakarta.ws.rs.core.Context;
import jakarta.ws.rs.core.HttpHeaders;
import jakarta.ws.rs.core.Response;
import org.apache.solr.core.SolrConfig;
import org.apache.solr.request.SolrQueryRequest;

/** Evaluates existence conditions for marked reads that do not provide a validator. */
@Priority(Priorities.USER + 1)
public class ExistingRepresentationPreconditions implements ContainerRequestFilter {
  @Context private ResourceInfo resourceInfo;

  @Override
  public void filter(ContainerRequestContext request) {
    if (resourceInfo == null
        || resourceInfo.getResourceMethod() == null
        || !("GET".equals(request.getMethod()) || "HEAD".equals(request.getMethod()))) {
      return;
    }
    var marker = resourceInfo.getResourceMethod().getAnnotation(ExistingRepresentation.class);
    if (marker == null) return;
    for (String name : marker.unlessQueryParamPresent()) {
      if (request.getUriInfo().getQueryParameters().containsKey(name)) return;
    }

    SolrQueryRequest solrRequest =
        (SolrQueryRequest) request.getProperty(RequestContextKeys.SOLR_QUERY_REQUEST);
    if (solrRequest == null || solrRequest.getCore() == null) return;
    SolrConfig.HttpCachingConfig caching =
        solrRequest.getCore().getSolrConfig().getHttpCachingConfig();

    // Read from the servlet request: Jersey's case-insensitive header map can use the default
    // locale when hashing header names, making lookups fail in locales such as Azerbaijani.
    HttpServletRequest servletRequest =
        (HttpServletRequest) request.getProperty(RequestContextKeys.HTTP_SERVLET_REQ);
    String ifMatch = servletRequest.getHeader(HttpHeaders.IF_MATCH);
    if (ifMatch != null && !"*".equals(ifMatch.trim())) {
      request.abortWith(Response.status(Response.Status.PRECONDITION_FAILED).build());
      return;
    }
    String ifNoneMatch = servletRequest.getHeader(HttpHeaders.IF_NONE_MATCH);
    if (!caching.isNever304() && ifNoneMatch != null && "*".equals(ifNoneMatch.trim())) {
      request.abortWith(Response.notModified().build());
    }
  }
}
