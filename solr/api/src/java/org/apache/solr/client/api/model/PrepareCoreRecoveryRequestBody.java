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
  @Schema(description = "If supplied, must match the replica's node in cluster state.")
  public String nodeName;

  @JsonProperty
  @Schema(
      description = "Core node name of the replica whose state is checked.",
      requiredMode = Schema.RequiredMode.REQUIRED)
  public String coreNodeName;

  @JsonProperty
  @Schema(
      description = "Desired replica state",
      requiredMode = Schema.RequiredMode.REQUIRED,
      allowableValues = {"active", "down", "recovering", "recovery_failed"})
  public String state;

  @JsonProperty
  @Schema(
      description =
          "If true, wait for the replica's node to be live; if false, wait for it to be absent"
              + " from live nodes. If omitted, do not check liveness.")
  public Boolean checkLive;

  @JsonProperty
  @Schema(description = "If true, reject a follower with HTTP 409 before queuing the request.")
  public Boolean onlyIfLeader;

  @JsonProperty
  @Schema(
      description =
          "If true, wait for the receiving core to be active both locally and in shard state."
              + " This does not require it to be the leader.")
  public Boolean onlyIfLeaderActive;
}
