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

import static org.apache.solr.client.api.util.Constants.GENERIC_ENTITY_PROPERTY;
import static org.apache.solr.client.api.util.Constants.INDEX_PATH_PREFIX;

import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.enums.ParameterIn;
import io.swagger.v3.oas.annotations.extensions.Extension;
import io.swagger.v3.oas.annotations.extensions.ExtensionProperty;
import io.swagger.v3.oas.annotations.media.ArraySchema;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.parameters.RequestBody;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.PUT;
import jakarta.ws.rs.Path;
import java.io.InputStream;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;
import org.apache.solr.client.api.model.FlexibleSolrJerseyResponse;
import org.apache.solr.client.api.util.StoreApiParameters;

/** Echoes the request's effective parameters, content streams and context. */
@Path(INDEX_PATH_PREFIX + "/debug")
public interface DebugDumpApi {
  @GET
  @StoreApiParameters
  @DumpParameters
  @Operation(
      summary = "Dump the request's parameters and context for a core or collection.",
      tags = {"cores"})
  FlexibleSolrJerseyResponse dumpRequest() throws Exception;

  @POST
  @StoreApiParameters
  @DumpParameters
  @Operation(
      summary = "Dump a POST request's parameters, content and context.",
      tags = {"cores"})
  FlexibleSolrJerseyResponse dumpPostRequest(
      @Parameter(required = true)
          @RequestBody(
              required = true,
              extensions = {
                @Extension(
                    properties = {
                      @ExtensionProperty(name = GENERIC_ENTITY_PROPERTY, value = "true")
                    })
              })
          InputStream requestBody)
      throws Exception;

  @PUT
  @StoreApiParameters
  @DumpParameters
  @Operation(
      summary = "Dump a PUT request's parameters, content and context.",
      tags = {"cores"})
  FlexibleSolrJerseyResponse dumpPutRequest(
      @Parameter(required = true)
          @RequestBody(
              required = true,
              extensions = {
                @Extension(
                    properties = {
                      @ExtensionProperty(name = GENERIC_ENTITY_PROPERTY, value = "true")
                    })
              })
          InputStream requestBody)
      throws Exception;

  /** Describes the dump controls. The handler also echoes arbitrary request parameters. */
  @Target(ElementType.METHOD)
  @Retention(RetentionPolicy.RUNTIME)
  @Parameter(
      name = "initArgs",
      in = ParameterIn.QUERY,
      description = "Include the handler's initialization arguments.",
      schema = @Schema(type = "boolean"))
  @Parameter(
      name = "getdefaults",
      in = ParameterIn.QUERY,
      description = "Include the handler's configured defaults.",
      schema = @Schema(type = "boolean"))
  @Parameter(
      name = "useParams",
      in = ParameterIn.QUERY,
      description = "Apply the named parameter sets.",
      schema = @Schema(type = "string"))
  @Parameter(
      name = "param",
      in = ParameterIn.QUERY,
      description = "Also look up these parameter names.",
      array = @ArraySchema(schema = @Schema(type = "string")))
  @interface DumpParameters {}
}
