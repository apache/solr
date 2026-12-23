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
package org.apache.solr.client.solrj.request.schema;

import org.apache.solr.client.solrj.SolrResponse;
import org.apache.solr.client.solrj.request.CollectionRequiringSolrRequest;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.common.params.SolrParams;

public abstract class AbstractSchemaRequest<T extends SolrResponse>
    extends CollectionRequiringSolrRequest<T> {
  private static final String INCLUDE_METADATA = "includeMetadata";
  private static final String SHOW_SOLR_METADATA = "showSolrMetadata";

  private SolrParams params;
  private boolean paramsAreOwn;

  public AbstractSchemaRequest(METHOD m, String path) {
    this(m, path, null);
  }

  public AbstractSchemaRequest(METHOD m, String path, SolrParams params) {
    super(m, path, SolrRequestType.ADMIN);
    this.paramsAreOwn = params == null;
    this.params = paramsAreOwn ? new ModifiableSolrParams() : params;
  }

  @Override
  public SolrParams getParams() {
    return params;
  }

  /**
   * Sets the {@code includeMetadata} parameter of a read request. The params given to the
   * constructor are not changed: the first call replaces them with a copy.
   */
  void includeMetadata(boolean includeMetadata) {
    setParam(INCLUDE_METADATA, includeMetadata);
  }

  /**
   * Sets the {@code showSolrMetadata} parameter of a read request, like {@link #includeMetadata}.
   */
  void showSolrMetadata(boolean showSolrMetadata) {
    setParam(SHOW_SOLR_METADATA, showSolrMetadata);
  }

  private void setParam(String name, boolean value) {
    if (!paramsAreOwn) {
      params = new ModifiableSolrParams(params);
      paramsAreOwn = true;
    }
    ((ModifiableSolrParams) params).set(name, value);
  }
}
