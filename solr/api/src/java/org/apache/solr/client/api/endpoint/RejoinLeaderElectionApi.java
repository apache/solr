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
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.PathParam;
import jakarta.ws.rs.QueryParam;
import org.apache.solr.client.api.model.AsyncJerseyResponse;

@Path("/cores/{coreName}/rejoin-leader-election")
public interface RejoinLeaderElectionApi {
  @POST
  @Operation(
      summary = "Request that a core rejoin its shard leader election.",
      description = "Requires a SolrCloud replica that participates in shard leader elections.",
      tags = {"cores"})
  AsyncJerseyResponse rejoinLeaderElection(
      @Parameter(description = "The name of the core.", required = true) @PathParam("coreName")
          String coreName,
      @Parameter(
              description =
                  "Request a place at the front of the election queue, behind the current"
                      + " leader. Defaults to false.")
          @QueryParam("rejoinAtHead")
          Boolean rejoinAtHead,
      @Parameter(description = "The id to associate with the async task.") @QueryParam("async")
          String asyncId)
      throws Exception;
}
