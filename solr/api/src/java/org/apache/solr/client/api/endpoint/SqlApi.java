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
import static org.apache.solr.client.api.util.Constants.RAW_OUTPUT_PROPERTY;

import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.extensions.Extension;
import io.swagger.v3.oas.annotations.extensions.ExtensionProperty;
import io.swagger.v3.oas.annotations.parameters.RequestBody;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.HeaderParam;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.QueryParam;
import jakarta.ws.rs.core.HttpHeaders;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.StreamingOutput;
import java.io.InputStream;
import org.apache.solr.client.api.model.SqlQueryRequestBody;
import org.apache.solr.client.api.util.StoreApiParameters;

/**
 * V2 API definition for running SQL queries. Needs the {@code sql} module.
 *
 * <p>Analogous to the v1 {@code /solr/indexName/sql} API. The response is the same tuple stream.
 */
@Path(INDEX_PATH_PREFIX + "/sql")
public interface SqlApi {

  @POST
  @StoreApiParameters
  @Consumes(MediaType.APPLICATION_JSON)
  @Produces(MediaType.APPLICATION_JSON)
  @Operation(
      summary = "Run a SQL query and stream the resulting tuples.",
      tags = {"sql"},
      extensions = {
        @Extension(properties = {@ExtensionProperty(name = RAW_OUTPUT_PROPERTY, value = "true")})
      })
  StreamingOutput querySql(@RequestBody(required = true) SqlQueryRequestBody requestBody)
      throws Exception;

  /**
   * Same as {@link #querySql}, with the statement as a plain-text body. Hidden from the OpenAPI
   * spec, which allows only one operation per path and method.
   */
  @POST
  @Consumes({"application/sql", MediaType.TEXT_PLAIN})
  @Produces(MediaType.APPLICATION_JSON)
  @Operation(hidden = true)
  StreamingOutput querySqlStatement(
      InputStream body,
      @HeaderParam(HttpHeaders.CONTENT_TYPE) String contentType,
      @QueryParam("aggregationMode") String aggregationMode,
      @QueryParam("numWorkers") Integer numWorkers,
      @QueryParam("includeMetadata") Boolean includeMetadata)
      throws Exception;
}
