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
package org.apache.solr.client.api.endpoint;

import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.parameters.RequestBody;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.PathParam;
import jakarta.ws.rs.QueryParam;
import org.apache.solr.client.api.model.AsyncJerseyResponse;
import org.apache.solr.client.api.model.PrepareCoreRecoveryRequestBody;

@Path("/cores/{coreName}/prep-recovery")
public interface PrepareCoreRecoveryApi {
  @POST
  @Operation(
      summary = "Check a replica's recovery state from a core in its shard.",
      description =
          "Send the request to the node hosting the receiving core, usually the shard leader."
              + " The replica to check is identified separately by coreNodeName."
              + " An active leader checking itself with onlyIfLeader=true can satisfy a wait"
              + " for recovering while remaining active.",
      tags = {"cores"})
  AsyncJerseyResponse prepareCoreRecovery(
      @Parameter(description = "The name of the receiving core.", required = true)
          @PathParam("coreName")
          String coreName,
      @Parameter(description = "A nonempty ID for the async task.", schema = @Schema(minLength = 1))
          @QueryParam("async")
          String asyncId,
      @RequestBody(description = "Recovery preparation parameters", required = true)
          PrepareCoreRecoveryRequestBody requestBody)
      throws Exception;
}
