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
package org.apache.solr.schema;

import static org.apache.solr.client.api.model.SchemaChange.OPERATION_TYPE_PROP;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonMappingException;
import java.util.HashMap;
import java.util.Map;
import org.apache.solr.client.api.model.AddCopyFieldOperation;
import org.apache.solr.client.api.model.DeleteCopyFieldOperation;
import org.apache.solr.client.api.model.DeleteDynamicFieldOperation;
import org.apache.solr.client.api.model.DeleteFieldOperation;
import org.apache.solr.client.api.model.DeleteFieldTypeOperation;
import org.apache.solr.client.api.model.SchemaChange;
import org.apache.solr.client.api.model.SetSchemaMetaOperation;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.util.CommandOperation;
import org.apache.solr.handler.api.V2ApiUtils;
import org.apache.solr.jersey.SolrJacksonMapper;

public class SchemaManagerUtils {
  public static SchemaChange convertToSchemaChangeOperations(CommandOperation toConvert) {
    final var opName = toConvert.name;
    if (SchemaManager.OpType.get(opName) == null) {
      throw new SolrException(SolrException.ErrorCode.BAD_REQUEST, "No such operation: " + opName);
    }

    final var operationData = new HashMap<>(toConvert.getDataMap());
    operationData.put(OPERATION_TYPE_PROP, opName);

    try {
      return SolrJacksonMapper.getObjectMapper().convertValue(operationData, SchemaChange.class);
    } catch (IllegalArgumentException e) {
      throw new SolrException(
          SolrException.ErrorCode.BAD_REQUEST, describeConversionError(opName, e), e);
    }
  }

  private static String describeConversionError(String opName, IllegalArgumentException e) {
    if (e.getCause() instanceof JsonMappingException cause && !cause.getPath().isEmpty()) {
      return "Invalid value of '"
          + cause.getPath().getFirst().getFieldName()
          + "' in '"
          + opName
          + "': "
          + cause.getOriginalMessage();
    }
    return "Invalid '" + opName + "' command: " + e.getMessage();
  }

  /**
   * Describes the properties of a command that has a fixed set of them, but was given others.
   *
   * @return the error message, or null if the command is valid in this respect
   */
  public static String describeUnknownProperties(SchemaChange op) {
    final var additional = op.getAdditionalProperties();
    if (op instanceof AddCopyFieldOperation) {
      return describeUnknownCopyFieldProperties(
          op.operationType,
          additional,
          IndexSchema.SOURCE,
          IndexSchema.DESTINATION,
          IndexSchema.MAX_CHARS);
    } else if (op instanceof DeleteCopyFieldOperation) {
      return describeUnknownCopyFieldProperties(
          op.operationType, additional, IndexSchema.SOURCE, IndexSchema.DESTINATION);
    } else if (op instanceof DeleteFieldOperation
        || op instanceof DeleteDynamicFieldOperation
        || op instanceof DeleteFieldTypeOperation) {
      return V2ApiUtils.describeUnknownProperties(op.operationType, additional, IndexSchema.NAME);
    } else if (op instanceof SetSchemaMetaOperation) {
      return V2ApiUtils.describeUnknownProperties(
          op.operationType, additional, SchemaMetadata.META);
    }
    return null; // the other commands accept any property, and validate it later
  }

  /**
   * Like {@link V2ApiUtils#describeUnknownProperties}, and explains that copyField rules have no
   * metadata if that is one of the unknown properties.
   */
  public static String describeUnknownCopyFieldProperties(
      String where, Map<String, Object> additional, String... allowed) {
    final String error = V2ApiUtils.describeUnknownProperties(where, additional, allowed);
    return additional.get(SchemaMetadata.META) != null
        ? error + "; copyField rules have no metadata"
        : error;
  }

  // TODO This utility exists because ManagedIndexSchema currently consumes op data in "Map" form.
  // This should be switched over to using SchemaChangeOperation, and this utility removed.
  public static Map<String, Object> convertToMap(SchemaChange toConvert) {

    return convertToMapExcluding(toConvert, OPERATION_TYPE_PROP);
  }

  public static Map<String, Object> convertToMapExcluding(
      SchemaChange toConvert, String... propsToOmit) {
    final var opMap =
        SolrJacksonMapper.getObjectMapper()
            .convertValue(toConvert, new TypeReference<Map<String, Object>>() {});
    if (propsToOmit != null) {
      for (String prop : propsToOmit) {
        opMap.remove(prop);
      }
    }
    return opMap;
  }
}
