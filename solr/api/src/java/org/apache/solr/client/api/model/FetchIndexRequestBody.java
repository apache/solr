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

/** Request body for the v2 replication fetch-index API. */
public class FetchIndexRequestBody {
  @Schema(
      description =
          "The leader core URL to fetch from. Defaults to the follower's configured leaderUrl.")
  @JsonProperty
  public String leaderUrl;

  @Schema(
      description =
          "Compress the index files during the transfer: 'internal' (Solr compresses them) or"
              + " 'external' (the leader's web server must honor Accept-Encoding: gzip)."
              + " No compression if omitted.",
      allowableValues = {"internal", "external"})
  @JsonProperty
  public String compression;
}
