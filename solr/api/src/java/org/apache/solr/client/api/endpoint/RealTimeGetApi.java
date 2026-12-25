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

import static org.apache.solr.client.api.util.Constants.INDEX_PATH_PREFIX;

import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.PathParam;
import jakarta.ws.rs.QueryParam;
import java.util.List;
import org.apache.solr.client.api.model.GetDocumentResponse;
import org.apache.solr.client.api.model.ListDocumentsResponse;
import org.apache.solr.client.api.util.StoreApiParameters;

/**
 * V2 API definition for "real-time get": fetching the latest, possibly uncommitted, version of
 * documents by their unique id.
 *
 * <p>Analogous to the v1 {@code /solr/indexName/get} API.
 */
@Path(INDEX_PATH_PREFIX + "/documents")
public interface RealTimeGetApi {

  @GET
  @Path("/{id}")
  @StoreApiParameters
  @Operation(
      summary = "Fetch the latest (possibly uncommitted) version of a document by its unique id.",
      tags = {"documents"})
  GetDocumentResponse getDocument(
      @Parameter(description = "The unique id of the document to fetch.", required = true)
          @PathParam("id")
          String id,
      @Parameter(description = "Comma-separated list of fields to return.") @QueryParam("fl")
          String fieldList)
      throws Exception;

  @GET
  @StoreApiParameters
  @Operation(
      summary =
          "Fetch the latest (possibly uncommitted) versions of several documents by their unique ids.",
      tags = {"documents"})
  ListDocumentsResponse listDocuments(
      @Parameter(
              description =
                  "Unique ids of the documents to fetch. Each value may itself be a comma-separated list.",
              required = true)
          @QueryParam("ids")
          List<String> ids,
      @Parameter(description = "Comma-separated list of fields to return.") @QueryParam("fl")
          String fieldList,
      @Parameter(description = "Filter queries; documents not matching all of them are omitted.")
          @QueryParam("fq")
          List<String> filterQueries)
      throws Exception;
}
