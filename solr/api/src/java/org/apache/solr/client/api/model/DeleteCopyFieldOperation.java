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

import com.fasterxml.jackson.annotation.JsonAlias;
import com.fasterxml.jackson.annotation.JsonFormat;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.util.List;

/**
 * The v1 {@code delete-copy-field} operation, which accepts one or more destinations via {@code
 * dest}; also the form passed to {@code SchemaManager}. The v2 bulk API uses {@link
 * DeleteCopyFieldRequest} instead.
 *
 * <p>{@link JsonTypeInfo.Id#NONE} disables the polymorphic typing inherited from {@link
 * SchemaChange}, which maps {@code delete-copy-field} to {@link DeleteCopyFieldRequest}. Once v1 is
 * removed, {@code SchemaManager} can accept {@link DeleteCopyFieldRequest} directly and this class
 * can be deleted.
 */
@JsonTypeInfo(use = JsonTypeInfo.Id.NONE)
public class DeleteCopyFieldOperation extends SchemaChange {
  @JsonProperty public String source;

  @JsonFormat(with = JsonFormat.Feature.ACCEPT_SINGLE_VALUE_AS_ARRAY)
  @JsonAlias("dest")
  public List<String> destinations;
}
