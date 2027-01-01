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
import io.swagger.v3.oas.annotations.media.Schema;
import java.util.List;
import java.util.Map;

/** Request diagnostics returned by the debug dump API. */
public class DebugDumpResponse extends SolrJerseyResponse {
  @JsonProperty
  @Schema(description = "Effective parameters, with multiple values in request order.")
  public Map<String, Object> params;

  @JsonProperty
  @Schema(description = "Requested path variables and their values.")
  public Map<String, String> urlTemplateValues;

  @JsonProperty
  @Schema(description = "Configured handler defaults, when requested.")
  public Object defaults;

  @JsonProperty
  @Schema(description = "Handler initialization arguments, when requested.")
  public Object initArgs;

  @JsonProperty
  @Schema(description = "One entry for each request body or uploaded file.")
  public List<ContentStreamInfo> streams;

  @JsonProperty
  @Schema(
      description =
          "Request context entries with simple values, such as the request path and HTTP method.")
  public Map<String, Object> context;

  /** A request body or uploaded file, with its content as text. */
  public static class ContentStreamInfo {
    @JsonProperty public String name;
    @JsonProperty public String sourceInfo;
    @JsonProperty public Long size;
    @JsonProperty public String contentType;
    @JsonProperty public String stream;
  }
}
