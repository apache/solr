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

import com.fasterxml.jackson.annotation.JsonAnySetter;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonSetter;
import com.fasterxml.jackson.annotation.Nulls;
import io.swagger.v3.oas.annotations.media.Schema;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** The fields of a Rule-Based Authorization permission, as created or updated by a caller. */
public class PermissionDefinition {
  @Schema(description = "The name of a predefined permission, e.g. 'read', 'update', 'all'.")
  @JsonProperty("name")
  public String name;

  @Schema(
      description =
          "The role(s) this permission is granted to. Use an empty list (or null) to require no"
              + " role.")
  @JsonProperty("role")
  @JsonSetter(nulls = Nulls.AS_EMPTY)
  public List<String> role;

  @Schema(
      description =
          "The collection(s) this permission applies to. Omit to match any collection; use an"
              + " empty list (or null) for requests not tied to a collection, such as the"
              + " Collections API.")
  @JsonProperty("collection")
  @JsonInclude(JsonInclude.Include.NON_NULL)
  @JsonSetter(nulls = Nulls.AS_EMPTY)
  public List<String> collection;

  @Schema(description = "The request path(s) this permission applies to.")
  @JsonProperty("path")
  public List<String> path;

  @Schema(description = "The HTTP method(s) this permission applies to.")
  @JsonProperty("method")
  public List<String> method;

  @Schema(description = "Request parameter values this permission is restricted to matching.")
  @JsonProperty("params")
  public Map<String, Object> params;

  @Schema(
      description =
          "Place the permission immediately before the permission with this id. Creating"
              + " without it appends at the end; updating with it moves the permission.")
  @JsonProperty("before")
  public String before;

  private final Map<String, Object> unknownFields = new LinkedHashMap<>();

  /** Request fields that match none of the above, kept so the server can reject them. */
  public Map<String, Object> unknownProperties() {
    return unknownFields;
  }

  @JsonAnySetter
  public void setUnknownProperty(String field, Object value) {
    unknownFields.put(field, value);
  }
}
