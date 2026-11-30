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

public class UpgradeCoreIndexRequestBody {

  @Schema(description = "Request ID to track this action which will be processed asynchronously.")
  @JsonProperty
  public String async;

  @Schema(
      description =
          "updateChain to be used for reindexing during index upgrade if you don't want to use the one used by /update by default")
  @JsonProperty
  public String updateChain;

  @Schema(
      description =
          "Maximum number of reindexing passes over the remaining older-format segments. A pass"
              + " leaves a document in place when a concurrent update changed it after the pass"
              + " read it (for example an in-place docValues update), and the next pass retries"
              + " it. Defaults to 5.")
  @JsonProperty
  public Integer maxPasses;

  @Schema(
      description =
          "When set to 'enable' or 'disable', only toggles an in-memory LatestVersionMergePolicy"
              + " on the core's IndexWriter, without reindexing. 'enable' stops older-format"
              + " segments from being merged with current-format ones; 'disable' removes a policy"
              + " installed this way. Used by the Collections API UPGRADEINDEX command to protect"
              + " every replica of a shard for the duration of an upgrade.")
  @JsonProperty
  public String latestVersionMergePolicy;

  @Schema(
      description =
          "When true, only checks whether the index contains old-format segments without performing"
              + " any upgrade. Returns the number of segments needing upgrade and whether the index"
              + " is already at the current Lucene format. No writes are performed.")
  @JsonProperty
  public Boolean checkOnly;
}
