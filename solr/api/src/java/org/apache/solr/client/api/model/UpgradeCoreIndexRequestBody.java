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
          "Internal flag set by the collection-level UPGRADEINDEX Collections API command to indicate"
              + " this upgrade is being coordinated by SolrCloud. When true, the SolrCloud guard is"
              + " bypassed, a local-only update chain is used (no distributed forwarding), and the"
              + " core's readOnly flag is temporarily cleared for the duration of the upgrade.")
  @JsonProperty
  public Boolean cloudMode;

  @Schema(
      description =
          "When true, only checks whether the index contains old-format segments without performing"
              + " any upgrade. Returns the number of segments needing upgrade and whether the index"
              + " is already at the current Lucene format. No writes are performed.")
  @JsonProperty
  public Boolean checkOnly;
}
