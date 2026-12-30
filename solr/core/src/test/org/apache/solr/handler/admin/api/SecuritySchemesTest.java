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

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.solr.SolrTestCase;
import org.apache.solr.common.SolrException;
import org.apache.solr.security.BasicAuthPlugin;

/** Tests the {@code scheme} parameter resolution shared by the user and role APIs. */
public class SecuritySchemesTest extends SolrTestCase {

  /** Per-scheme plugins in order; names listed in {@code stores} get a user store. */
  private static Map<String, Object> plugins(String names, String... stores) {
    var plugins = new LinkedHashMap<String, Object>();
    for (String name : names.split(",")) {
      plugins.put(name, List.of(stores).contains(name) ? new BasicAuthPlugin() : new Object());
    }
    return plugins;
  }

  private static String resolve(String scheme, Map<String, ?> plugins) {
    return SecuritySchemes.resolve(scheme, plugins, BasicAuthPlugin.class);
  }

  public void testMissingSchemeDefaultsToTheOnlyStoringScheme() {
    assertEquals("basic", resolve(null, plugins("basic", "basic")));
    assertEquals("basic", resolve("", plugins("basic", "basic")));
    assertEquals("basic", resolve(null, plugins("bearer,basic", "basic")));
  }

  public void testExplicitSchemeIsKept() {
    assertEquals("bearer", resolve("bearer", plugins("basic,bearer", "basic")));
  }

  public void testMissingSchemeIsRequiredWhenAmbiguous() {
    var e =
        expectThrows(
            SolrException.class, () -> resolve(null, plugins("basic,svc", "basic", "svc")));
    assertEquals(400, e.code());
    assertTrue(e.getMessage(), e.getMessage().contains("Missing required parameter 'scheme'"));
  }

  public void testNoStoringSchemeIsReported() {
    var e = expectThrows(SolrException.class, () -> resolve(null, plugins("bearer")));
    assertEquals(400, e.code());
    assertTrue(
        e.getMessage(),
        e.getMessage().contains("No configured MultiAuth scheme uses BasicAuthPlugin"));
  }

  public void testSchemeIsRejectedForOtherPlugins() {
    assertNull(resolve(null, null));
    expectThrows(SolrException.class, () -> resolve("basic", null));
  }
}
