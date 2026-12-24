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
package org.apache.solr.handler.admin.api;

import java.util.List;
import java.util.Map;
import org.apache.solr.SolrTestCase;
import org.apache.solr.common.SolrException;

/** Tests the {@code scheme} parameter resolution shared by the user and role APIs. */
public class SecuritySchemesTest extends SolrTestCase {

  private static Map<String, Object> withSchemes(String... names) {
    return Map.of(
        "class",
        "solr.MultiAuthPlugin",
        "schemes",
        List.of(names).stream().map(n -> Map.of("scheme", n)).toList());
  }

  public void testMissingSchemeDefaultsToTheOnlyScheme() {
    assertEquals("basic", SecuritySchemes.resolve(null, true, withSchemes("basic")));
    assertEquals("basic", SecuritySchemes.resolve("", true, withSchemes("basic")));
    assertEquals("basic", SecuritySchemes.resolve("basic", true, withSchemes("basic")));
  }

  public void testMissingSchemeIsRequiredWithSeveralSchemes() {
    var e =
        expectThrows(
            SolrException.class,
            () -> SecuritySchemes.resolve(null, true, withSchemes("basic", "bearer")));
    assertEquals(400, e.code());
    assertEquals("bearer", SecuritySchemes.resolve("bearer", true, withSchemes("basic", "bearer")));
  }

  public void testSchemeIsRejectedForSingleSchemePlugins() {
    assertNull(SecuritySchemes.resolve(null, false, Map.of("class", "solr.BasicAuthPlugin")));
    expectThrows(
        SolrException.class,
        () -> SecuritySchemes.resolve("basic", false, Map.of("class", "solr.BasicAuthPlugin")));
  }
}
