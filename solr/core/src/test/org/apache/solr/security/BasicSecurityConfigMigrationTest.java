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

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.apache.solr.SolrTestCase;
import org.apache.solr.common.util.Utils;
import org.junit.Test;

/** Converting a legacy Basic security.json file in SOLR_HOME to MultiAuth format version 2. */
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
  public void testMigratesLegacyFileInPlace() throws Exception {
    Path file = createTempDir().resolve("security.json");
    Files.writeString(file, LEGACY);

    assertTrue(BasicSecurityConfigMigration.migrateFile(file));

    Map<?, ?> migrated = (Map<?, ?>) Utils.fromJSON(Files.readAllBytes(file));
    assertEquals(2L, ((Number) migrated.get("formatVersion")).longValue());
    Map<?, ?> authn = (Map<?, ?>) migrated.get("authentication");
    assertEquals("solr.MultiAuthPlugin", authn.get("class"));
    Map<?, ?> scheme = (Map<?, ?>) ((List<?>) authn.get("schemes")).getFirst();
    assertEquals("basic", scheme.get("scheme"));
    assertEquals(Map.of("solr", "hash salt"), scheme.get("credentials"));
    Map<?, ?> authz = (Map<?, ?>) migrated.get("authorization");
    assertEquals("solr.MultiAuthRuleBasedAuthorizationPlugin", authz.get("class"));
    assertEquals(
        List.of(Map.of("name", "security-edit", "role", "admin")), authz.get("permissions"));
    assertFalse(Files.exists(file.resolveSibling("security.json.migrating")));
    assertEquals(LEGACY, Files.readString(file.resolveSibling("security.json.legacy")));

    byte[] once = Files.readAllBytes(file);
    assertFalse(BasicSecurityConfigMigration.migrateFile(file));
    assertArrayEquals(once, Files.readAllBytes(file));
  }

  @Test
  public void testWritesThroughSymlink() throws Exception {
    Path dir = createTempDir();
    Path managed = Files.writeString(dir.resolve("managed.json"), LEGACY);
    Path link = dir.resolve("security.json");
    try {
      Files.createSymbolicLink(link, managed);
    } catch (UnsupportedOperationException | IOException | SecurityException e) {
      // The test security policy does not allow symbolic links.
      assumeNoException("Cannot create a symbolic link here", e);
    }

    assertTrue(BasicSecurityConfigMigration.migrateFile(link));

    assertTrue(Files.isSymbolicLink(link));
    assertTrue(Files.readString(managed).contains("MultiAuthPlugin"));
    assertEquals(LEGACY, Files.readString(dir.resolve("managed.json.legacy")));
  }

  @Test
  public void testRollbackMarkerStopsMigration() throws Exception {
    Path file = createTempDir().resolve("security.json");
    String marked = LEGACY.replaceFirst("\\{", "{\"skipFormatMigration\": true,");
    Files.writeString(file, marked);
    assertFalse(BasicSecurityConfigMigration.migrateFile(file));
    assertEquals(marked, Files.readString(file));
  }

  @Test
  public void testLeavesOtherFilesAlone() throws Exception {
    Path dir = createTempDir();
    assertFalse(BasicSecurityConfigMigration.migrateFile(dir.resolve("missing.json")));

    for (String content : new String[] {"{}", "not json", "{\"authentication\":{}}"}) {
      Path file = dir.resolve("security.json");
      Files.writeString(file, content);
      assertFalse(content, BasicSecurityConfigMigration.migrateFile(file));
      assertEquals(content, Files.readString(file, StandardCharsets.UTF_8));
    }
  }
}
