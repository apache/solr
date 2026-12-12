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

/** Options for moving a replica to a different node. */
public class MoveReplicaRequestBody {
  @JsonProperty(required = true)
  @Schema(description = "The destination Solr node")
  public String targetNode;

  @JsonProperty
  @Schema(description = "Wait for the replica on the destination node to become active")
  public Boolean waitForFinalState;

  @JsonProperty
  @Schema(
      description =
          "Seconds to wait for the new replica to become live before deleting the old one. Defaults to 600.")
  public Integer timeout;

  @JsonProperty
  @Schema(
      description =
          "On shared storage, move the replica in place instead of copying its index. Defaults to true.")
  public Boolean inPlaceMove;

  @JsonProperty
  @Schema(description = "Resolve the collection name in the path as an alias")
  public Boolean followAliases;

  @JsonProperty
  @Schema(description = "Request ID to track this action, which will be processed asynchronously")
  public String async;
}
