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
import java.util.Set;
import java.util.function.Predicate;
import java.util.stream.Stream;
import org.apache.solr.SolrTestCase;
import org.apache.solr.common.SolrException;

/** Tests the {@code scheme} parameter resolution shared by the user and role APIs. */
public class SecuritySchemesTest extends SolrTestCase {

  private static Map<String, Object> withSchemes(String... names) {
    return Map.of(
        "class",
        "solr.MultiAuthPlugin",
        "schemes",
        Stream.of(names).map(n -> Map.of("scheme", n)).toList());
  }

  /** Schemes whose users Solr stores, as decided by the API from the live plugins. */
  private static Predicate<String> stores(String... names) {
    return Set.of(names)::contains;
  }

  public void testMissingSchemeDefaultsToTheOnlyStoringScheme() {
    assertEquals(
        "basic", SecuritySchemes.resolve(null, true, withSchemes("basic"), stores("basic")));
    assertEquals("basic", SecuritySchemes.resolve("", true, withSchemes("basic"), stores("basic")));
    assertEquals(
        "basic",
        SecuritySchemes.resolve(null, true, withSchemes("bearer", "basic"), stores("basic")));
  }

  public void testExplicitSchemeIsKept() {
    assertEquals(
        "bearer",
        SecuritySchemes.resolve("bearer", true, withSchemes("basic", "bearer"), stores("basic")));
  }

  public void testMissingSchemeIsRequiredWhenAmbiguousOrAbsent() {
    for (var stores : List.of(stores("basic", "xbasic"), stores())) {
      var e =
          expectThrows(
              SolrException.class,
              () -> SecuritySchemes.resolve(null, true, withSchemes("basic", "xbasic"), stores));
      assertEquals(400, e.code());
    }
  }

  public void testSchemeIsRejectedForOtherPlugins() {
    var basic = Map.<String, Object>of("class", "solr.BasicAuthPlugin");
    assertNull(SecuritySchemes.resolve(null, false, basic, stores()));
    expectThrows(
        SolrException.class, () -> SecuritySchemes.resolve("basic", false, basic, stores()));
  }
}
