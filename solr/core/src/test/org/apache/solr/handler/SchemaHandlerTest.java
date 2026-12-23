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
package org.apache.solr.handler;

import java.util.List;
import org.apache.solr.SolrTestCase;
import org.apache.solr.client.api.model.SolrJerseyResponse;
import org.apache.solr.common.util.SimpleOrderedMap;
import org.apache.solr.response.SolrQueryResponse;
import org.junit.Test;

/** Unit tests for {@link SchemaHandler} */
public class SchemaHandlerTest extends SolrTestCase {

  private static SolrJerseyResponse v2Response(String warning) {
    final var response = new SolrJerseyResponse();
    if (warning != null) {
      response.responseHeader.setUnknownProperty("warnings", List.of(warning));
    }
    return response;
  }

  @Test
  public void testSquashWithWarningsAppendsToExistingWarnings() {
    final var rsp = new SolrQueryResponse();
    rsp.addResponseHeader(new SimpleOrderedMap<>());

    SchemaHandler.squashWithWarnings(rsp, v2Response(null));
    assertNull(rsp.getResponseHeader().get("warnings"));

    SchemaHandler.squashWithWarnings(rsp, v2Response("first"));
    SchemaHandler.squashWithWarnings(rsp, v2Response("second"));
    assertEquals(List.of(List.of("first", "second")), rsp.getResponseHeader().getAll("warnings"));
  }

  @Test
  public void testSquashWithWarningsWithoutResponseHeader() {
    final var rsp = new SolrQueryResponse();
    assertNull(rsp.getResponseHeader());
    SchemaHandler.squashWithWarnings(rsp, v2Response("warning"));
    assertNull(rsp.getResponseHeader());
  }
}
