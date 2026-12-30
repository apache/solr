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

package org.apache.solr.security;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import org.apache.solr.SolrTestCase;
import org.junit.Test;

/** Converting a legacy Basic security configuration to MultiAuth format version 2. */
public class BasicSecurityConfigMigrationTest extends SolrTestCase {

  private static final String LEGACY =
      """
      {
        "authentication": {"class": "solr.BasicAuthPlugin", "blockUnknown": true,
          "credentials": {"solr": "hash salt"}},
        "authorization": {"class": "solr.RuleBasedAuthorizationPlugin",
          "user-role": {"solr": "admin"},
          "permissions": [{"name": "security-edit", "role": "admin"}]}
      }
      """;

  @Test
  public void testConvertsLegacyConfiguration() {
    Map<String, Object> migrated =
        BasicSecurityConfigMigration.migrateBasicSecurityConfig(
            LEGACY.getBytes(StandardCharsets.UTF_8), 0);
    assertEquals(2, ((Number) migrated.get("formatVersion")).intValue());
    Map<?, ?> authn = (Map<?, ?>) migrated.get("authentication");
    assertEquals("solr.MultiAuthPlugin", authn.get("class"));
    Map<?, ?> scheme = (Map<?, ?>) ((List<?>) authn.get("schemes")).getFirst();
    assertEquals("basic", scheme.get("scheme"));
    assertEquals(Map.of("solr", "hash salt"), scheme.get("credentials"));
    Map<?, ?> authz = (Map<?, ?>) migrated.get("authorization");
    assertEquals("solr.MultiAuthRuleBasedAuthorizationPlugin", authz.get("class"));
    assertEquals(
        List.of(Map.of("name", "security-edit", "role", "admin")), authz.get("permissions"));
  }
}
