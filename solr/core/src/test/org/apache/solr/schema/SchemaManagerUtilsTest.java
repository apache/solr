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

import static org.hamcrest.Matchers.containsStringIgnoringCase;
import static org.hamcrest.Matchers.instanceOf;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import org.apache.solr.SolrTestCase;
import org.apache.solr.client.api.model.SchemaChange;
import org.apache.solr.client.api.model.UpsertFieldOperation;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.util.CommandOperation;
import org.apache.solr.jersey.SolrJacksonMapper;
import org.junit.Test;

/** Unit tests for {@link SchemaManagerUtils} */
public class SchemaManagerUtilsTest extends SolrTestCase {

  @Test
  public void testReportsErrorWhenOperationNameNotRecognized() {
    final var unknownOperationNameCommand = new CommandOperation("unknownOpName", Map.of());

    final var thrown =
        expectThrows(
            SolrException.class,
            () -> {
              SchemaManagerUtils.convertToSchemaChangeOperations(unknownOperationNameCommand);
            });
    assertEquals(400, thrown.code());
    assertThat(thrown.getMessage(), containsStringIgnoringCase("no such operation"));
    assertThat(thrown.getMessage(), containsStringIgnoringCase("unknownOpName"));
  }

  // Not worth testing each and every SchemaChangeOperation, but try a sample one.
  @Test
  public void testConvertsCommandOperationToSchemaOperation() {
    final var replaceFieldDataMap = new HashMap<String, Object>();
    replaceFieldDataMap.put("name", "someFieldName");
    replaceFieldDataMap.put("type", "my.FieldType");
    replaceFieldDataMap.put("stored", true);
    final var replaceFieldGeneric = new CommandOperation("replace-field", replaceFieldDataMap);

    final var replaceFieldSchemaOp =
        SchemaManagerUtils.convertToSchemaChangeOperations(replaceFieldGeneric);

    assertThat(replaceFieldSchemaOp, instanceOf(UpsertFieldOperation.class));
    final var replaceFieldSchemaOpCast = (UpsertFieldOperation) replaceFieldSchemaOp;
    assertEquals("someFieldName", replaceFieldSchemaOpCast.name);
    assertEquals("my.FieldType", replaceFieldSchemaOpCast.type);
    assertEquals(Boolean.TRUE, replaceFieldSchemaOpCast.getAdditionalProperties().get("stored"));
  }

  @Test
  public void testUnknownPropertiesWithNullValueAreNotReported() throws Exception {
    assertNull(
        SchemaManagerUtils.describeUnknownProperties(
            parseV2(
                """
                {"operationType": "add-copy-field", "source": "s", "dest": "d",
                 "bogus": null, "meta": null}""")));
    assertEquals(
        "Unknown property 'maxchars' in 'add-copy-field':"
            + " only 'source', 'dest' and 'maxChars' are allowed",
        SchemaManagerUtils.describeUnknownProperties(
            parseV2(
                """
                {"operationType": "add-copy-field", "source": "s", "dest": "d",
                 "maxchars": 10, "bogus": null, "meta": null}""")));
  }

  @Test
  public void testUpsertCommandsKeepPropertiesWithNullValue() throws Exception {
    final var op =
        parseV2(
            """
            {"operationType": "add-field", "name": "n", "type": "t", "meta": null}""");
    assertNull(SchemaManagerUtils.describeUnknownProperties(op));
    assertEquals(Set.of("meta"), op.getAdditionalProperties().keySet());
  }

  /** Parses a command as the v2 API does. The v1 conversion drops properties that are null. */
  private static SchemaChange parseV2(String json) throws Exception {
    return SolrJacksonMapper.getObjectMapper().readValue(json, SchemaChange.class);
  }

  @Test
  public void testReportsErrorWhenPropertyValueHasTheWrongType() {
    // an immutable map: the Schema Designer passes these
    final var badMaxChars =
        new CommandOperation(
            "add-copy-field", Map.of("source", "s", "dest", "d", "maxChars", "abc"));

    final var thrown =
        expectThrows(
            SolrException.class,
            () -> SchemaManagerUtils.convertToSchemaChangeOperations(badMaxChars));
    assertEquals(400, thrown.code());
    assertThat(thrown.getMessage(), containsStringIgnoringCase("'maxChars' in 'add-copy-field'"));
    assertThat(thrown.getMessage(), containsStringIgnoringCase("abc"));
  }
}
