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
package org.apache.solr.handler;

import java.io.IOException;
import java.util.Collection;
import java.util.List;
import org.apache.solr.api.Api;
import org.apache.solr.api.JerseyResource;
import org.apache.solr.common.util.NamedList;
import org.apache.solr.common.util.StrUtils;
import org.apache.solr.core.PluginInfo;
import org.apache.solr.handler.admin.api.DebugDump;
import org.apache.solr.request.SolrQueryRequest;
import org.apache.solr.request.SolrRequestHandler;
import org.apache.solr.response.SolrQueryResponse;
import org.apache.solr.security.AuthorizationContext;

public class DumpRequestHandler extends RequestHandlerBase {
  @Override
  public Boolean registerV2() {
    return isDefaultDumpHandler();
  }

  private boolean isDefaultDumpHandler() {
    // Subclasses may override the response or permission of the legacy handler.
    return getClass() == DumpRequestHandler.class
        && getPluginInfo() != null
        && "/debug/dump".equals(getPluginInfo().name);
  }

  @Override
  public Collection<Class<? extends JerseyResource>> getJerseyResources() {
    return isDefaultDumpHandler() ? List.of(DebugDump.class) : List.of();
  }

  @Override
  public Collection<Api> getApis() {
    if (isDefaultDumpHandler()) {
      String registerPath = getPluginInfo().attributes.get("registerPath");
      if (registerPath == null || !StrUtils.splitSmart(registerPath, ',').contains("/v2")) {
        return List.of();
      }
    }
    return super.getApis();
  }

  @Override
  public void handleRequestBody(SolrQueryRequest req, SolrQueryResponse rsp) throws IOException {
    DebugDump.invokeWithV1Params(req, rsp, initArgs);
  }

  //////////////////////// SolrInfoMBeans methods //////////////////////

  @Override
  public String getDescription() {
    return "Dump handler (debug)";
  }

  @Override
  public SolrRequestHandler getSubHandler(String subPath) {
    if (subpaths != null && subpaths.contains(subPath)) return this;
    return null;
  }

  private List<String> subpaths;

  @Override
  public void init(NamedList<?> args) {
    super.init(args);
    if (args != null) {
      @SuppressWarnings("unchecked")
      NamedList<String> nl = (NamedList<String>) args.get(PluginInfo.DEFAULTS);
      if (nl != null) subpaths = nl.getAll("subpath");
    }
  }

  @Override
  public Name getPermissionName(AuthorizationContext request) {
    return Name.ALL;
  }
}
