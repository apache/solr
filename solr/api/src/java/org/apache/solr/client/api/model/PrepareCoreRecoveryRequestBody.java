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

public class PrepareCoreRecoveryRequestBody {
  @JsonProperty
  @Schema(
      description = "Node that hosts the specified replica. Required when checkLive is provided.")
  public String nodeName;

  @JsonProperty
  @Schema(description = "Replica core node name", requiredMode = Schema.RequiredMode.REQUIRED)
  public String coreNodeName;

  @JsonProperty
  @Schema(
      description = "Desired replica state",
      requiredMode = Schema.RequiredMode.REQUIRED,
      allowableValues = {"active", "down", "recovering", "recovery_failed"})
  public String state;

  @JsonProperty public Boolean checkLive;

  @JsonProperty public Boolean onlyIfLeader;

  @JsonProperty public Boolean onlyIfLeaderActive;

  @JsonProperty public String async;
}
