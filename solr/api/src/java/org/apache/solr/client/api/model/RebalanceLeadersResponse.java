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
import java.util.Map;

/** Results of rebalancing preferred leaders in a collection. */
public class RebalanceLeadersResponse extends SolrJerseyResponse {
  @JsonProperty("Summary")
  @Schema(
      description =
          "Overall outcome, keyed by 'Success' or 'Failure', with a human-readable message")
  public Map<String, String> summary;

  @JsonProperty
  @Schema(description = "Shards whose leader was changed, keyed by shard name")
  public Map<String, ReplicaResult> successes;

  @JsonProperty
  @Schema(description = "Shards whose leader could not be changed, keyed by shard name")
  public Map<String, ReplicaResult> failures;

  @JsonProperty
  @Schema(description = "Preferred leaders that already led their shard, keyed by replica name")
  public Map<String, ReplicaResult> alreadyLeaders;

  @JsonProperty
  @Schema(
      description = "Preferred leaders skipped because they are inactive, keyed by replica name")
  public Map<String, ReplicaResult> inactivePreferreds;

  /** The outcome for a single shard or replica. */
  public static class ReplicaResult {
    @JsonProperty
    @Schema(description = "One of 'success', 'failed' or 'skipped'")
    public String status;

    @JsonProperty public String msg;
  }
}
