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
import com.fasterxml.jackson.annotation.JsonProperty;
import io.swagger.v3.oas.annotations.media.Schema;
import java.util.LinkedHashMap;
import java.util.Map;

/** A Rule-Based Authorization permission, as created or updated by a caller. */
public class PermissionDefinition extends PermissionAttributes {
  @Schema(
      description =
          "Place the permission immediately before the permission with this id. Creating"
              + " without it appends at the end; updating with it moves the permission.")
  @JsonProperty("before")
  public String before;

  // Unknown fields are collected only so the server can reject them with a clear error; they are
  // not part of the API, so the schema does not advertise additional properties.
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
