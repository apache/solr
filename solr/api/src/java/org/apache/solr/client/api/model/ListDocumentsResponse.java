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
package org.apache.solr.client.api.model;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.List;
import java.util.Map;

/**
 * Response for fetching several documents by id ({@code GET .../documents?ids=...}).
 *
 * <p>Requested ids that don't exist, or that are excluded by a filter query, are omitted.
 */
public class ListDocumentsResponse extends SolrJerseyResponse {

  /** The number of documents found. */
  @JsonProperty("numFound")
  public long numFound;

  /**
   * The documents found, each as a map from field name to value. Multi-valued fields have a list as
   * their value.
   */
  @JsonProperty("documents")
  public List<Map<String, Object>> documents;
}
