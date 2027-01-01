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

/** Request body for restoring a core's index from a backup taken via the replication handler */
public class ReplicationRestoreRequestBody {

  @Schema(
      description =
          "The name of the backup to restore, i.e. the backup in a directory called snapshot.<name>."
              + " If omitted, the most recent unnamed (timestamped) backup in the location is used.")
  @JsonProperty
  public String name;

  @Schema(
      description =
          "The location of the backup.  Defaults to the core's data directory when using the"
              + " local filesystem repository.")
  @JsonProperty
  public String location;

  @Schema(description = "The name of the backup repository holding the backup.")
  @JsonProperty
  public String repository;
}
