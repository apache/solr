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

package org.apache.solr.jersey;

import static jakarta.ws.rs.core.HttpHeaders.ACCEPT;
import static jakarta.ws.rs.core.HttpHeaders.CONTENT_TYPE;
import static jakarta.ws.rs.core.MediaType.APPLICATION_JSON;
import static org.apache.solr.common.params.CommonParams.WT;
import static org.apache.solr.jersey.RequestContextKeys.SOLR_PARAMS;

import jakarta.ws.rs.container.ContainerRequestContext;
import jakarta.ws.rs.container.ContainerResponseContext;
import jakarta.ws.rs.container.ContainerResponseFilter;
import jakarta.ws.rs.container.ResourceInfo;
import jakarta.ws.rs.core.Context;
import java.io.IOException;
import org.apache.solr.common.params.SolrParams;
import org.apache.solr.logging.DeprecationLog;
import org.glassfish.jersey.server.ExtendedUriInfo;
import org.glassfish.jersey.server.model.ResourceMethod;

/**
 * Defaults the response content-type to JSON, unless the client sent an 'Accept' header or the
 * matched endpoint declares its own formats via {@code Produces}. The 'wt' parameter is ignored.
 */
public class MediaTypeOverridingFilter implements ContainerResponseFilter {

  @Context private ResourceInfo resourceInfo;

  @Override
  public void filter(
      ContainerRequestContext requestContext, ContainerResponseContext responseContext)
      throws IOException {

    // SolrJ sends both 'wt' (still needed by v2 paths served by the legacy framework) and 'Accept',
    // so only warn callers who appear to be relying on 'wt' alone. 'wt=json' matches the default.
    final boolean explicitAccept = hasExplicitAccept(requestContext);
    final SolrParams params = (SolrParams) requestContext.getProperty(SOLR_PARAMS);
    final String wt = params == null ? null : params.get(WT);
    if (wt != null && !"json".equals(wt) && !explicitAccept) {
      DeprecationLog.log(
          "v2-wt-param",
          "The 'wt' request parameter has no effect on v2 API response format and is ignored; "
              + "use the 'Accept' header instead.");
    }

    // Solr has historically ignored client/server error responses here, so maintain that
    // behavior for compatibility.
    if (responseContext.getStatus() >= 400) {
      return;
    }

    if (resourceInfo.getResourceClass() == null || declaresProducedTypes(requestContext)) {
      return;
    }

    if (!explicitAccept) {
      responseContext.getHeaders().putSingle(CONTENT_TYPE, APPLICATION_JSON);
    }
  }

  private static boolean hasExplicitAccept(ContainerRequestContext requestContext) {
    return requestContext.getHeaders().containsKey(ACCEPT)
        && !"*/*".equals(requestContext.getHeaderString(ACCEPT));
  }

  private static boolean declaresProducedTypes(ContainerRequestContext requestContext) {
    if (!(requestContext.getUriInfo() instanceof ExtendedUriInfo uriInfo)) {
      return false;
    }
    final ResourceMethod method = uriInfo.getMatchedResourceMethod();
    return method != null && !method.getProducedTypes().isEmpty();
  }
}
