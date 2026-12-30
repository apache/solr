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

package org.apache.solr.jersey;

import static org.apache.solr.jersey.MessageBodyReaders.REQUEST_MAPPER;
import static org.hamcrest.Matchers.startsWith;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.exc.InvalidDefinitionException;
import java.util.List;
import org.apache.solr.SolrTestCase;
import org.apache.solr.client.api.model.CreateCollectionRequestBody;
import org.apache.solr.client.api.model.LogLevelChange;
import org.apache.solr.client.api.model.UpsertFieldOperation;
import org.apache.solr.common.SolrException;
import org.junit.Test;

/** Unit tests for {@link UnknownPropertyHandler}, with the mapper that reads v2 request bodies. */
public class UnknownPropertyHandlerTest extends SolrTestCase {

  private static String errorFor(String json, TypeReference<?> type) {
    final var e =
        expectThrows(JsonProcessingException.class, () -> REQUEST_MAPPER.readValue(json, type));
    final SolrException converted = UnknownPropertyHandler.toSolrException(e, "the request body");
    assertEquals(SolrException.ErrorCode.BAD_REQUEST.code, converted.code());
    return converted.getMessage();
  }

  @Test
  public void testInvalidJsonIsABadRequest() {
    final var type = new TypeReference<CreateCollectionRequestBody>() {};
    assertThat(
        errorFor("{\"name\":\"c\", \"router\":{\"field\":[1]}}", type),
        startsWith("Invalid value of 'router.field' in the request body: "));
    assertThat(
        errorFor("[{\"name\":\"c\"}]", type), startsWith("Invalid content in the request body: "));
    assertThat(errorFor("{\"name\":", type), startsWith("Invalid JSON in the request body: "));
  }

  @Test
  public void testFaultyClassIsNotABadRequest() {
    final var e =
        expectThrows(
            InvalidDefinitionException.class,
            () -> REQUEST_MAPPER.readValue("{\"a\":1}", Runnable.class));
    assertEquals(
        SolrException.ErrorCode.SERVER_ERROR.code,
        UnknownPropertyHandler.toSolrException(e, "the request body").code());
  }

  @Test
  public void testCommentsAreAccepted() throws Exception {
    final var body =
        REQUEST_MAPPER.readValue(
            "{/* why */ \"name\":\"c\" // which\n}", CreateCollectionRequestBody.class);
    assertEquals("c", body.name);
  }

  @Test
  public void testMessageNamesUnknownAndKnownProperties() {
    assertEquals(
        "Unknown property '[1].levl' in the request body: known properties are 'level', 'logger'",
        errorFor(
            "[{\"logger\":\"a\"}, {\"logger\":\"b\", \"levl\":\"WARN\"}]",
            new TypeReference<List<LogLevelChange>>() {}));
  }

  @Test
  public void testNestedObject() {
    assertEquals(
        "Unknown property 'router.feild' in the request body: known properties are 'field', 'name'",
        errorFor(
            "{\"name\":\"c\", \"router\":{\"feild\":{\"a\":1}}}",
            new TypeReference<CreateCollectionRequestBody>() {}));
  }

  @Test
  public void testNullIsIgnored() throws Exception {
    final var body =
        REQUEST_MAPPER.readValue(
            "{\"future\":null, \"router\":{\"future\":null, \"field\":\"f\"}, \"name\":\"c\"}",
            CreateCollectionRequestBody.class);
    assertEquals("c", body.name);
    assertEquals("f", body.router.field);
  }

  @Test
  public void testClassThatCollectsAdditionalPropertiesIsNotAffected() throws Exception {
    final var body =
        REQUEST_MAPPER.readValue(
            "{\"operationType\":\"add-field\", \"name\":\"f\", \"stored\":true}",
            UpsertFieldOperation.class);
    assertEquals(true, body.getAdditionalProperties().get("stored"));
  }
}
