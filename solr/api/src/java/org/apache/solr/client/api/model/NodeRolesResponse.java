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

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonSetter;
import com.fasterxml.jackson.annotation.Nulls;
import io.swagger.v3.oas.annotations.media.Schema;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Node role assignments grouped by role and mode. */
public class NodeRolesResponse extends SolrJerseyResponse {
  @JsonProperty("node-roles")
  @Schema(description = "Node names by role and mode. A mode with no nodes has an empty list.")
  public Map<String, Map<String, List<String>>> nodeRoles;

  @JsonSetter(value = "node-roles", nulls = Nulls.FAIL, contentNulls = Nulls.FAIL)
  private void setNodeRoles(Map<String, RoleModes> roles) {
    nodeRoles = new LinkedHashMap<>();
    roles.forEach((role, value) -> nodeRoles.put(role, value.modes));
  }

  /** Older servers can return [] for a role before its first mode exists in ZooKeeper. */
  private static final class RoleModes {
    final Map<String, List<String>> modes;

    @JsonCreator(mode = JsonCreator.Mode.DELEGATING)
    RoleModes(Map<String, List<String>> modes) {
      this.modes = modes;
    }

    @JsonCreator(mode = JsonCreator.Mode.DELEGATING)
    RoleModes(List<?> legacyModes) {
      if (!legacyModes.isEmpty()) {
        throw new IllegalArgumentException("Expected a mode map or an empty array for a node role");
      }
      modes = new LinkedHashMap<>();
    }
  }
}
