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

/** V2 API for asking a SolrCloud core to start recovery. */
@Path("/cores/{coreName}/request-recovery")
public interface RequestCoreRecoveryApi {
  @POST
  @Operation(
      summary = "Request recovery for a SolrCloud core.",
      description =
          "Acknowledges the request; recovery runs in the background and may be skipped during"
              + " shutdown or when another recovery is queued.",
      tags = {"cores"})
  AsyncJerseyResponse requestCoreRecovery(
      @Parameter(description = "The name of the core.", required = true) @PathParam("coreName")
          String coreName,
      @Parameter(description = "The id to associate with the async task.") @QueryParam("async")
          String asyncId)
      throws Exception;
}
