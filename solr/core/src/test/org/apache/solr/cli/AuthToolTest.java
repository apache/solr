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

package org.apache.solr.cli;

import static org.apache.solr.common.cloud.ZkStateReader.LIVE_NODE_SECURITY_CONFIG_VERSIONS;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import org.apache.commons.io.file.PathUtils;
import org.apache.solr.cloud.SolrCloudTestCase;
import org.apache.solr.security.Sha256AuthenticationProvider;
import org.apache.zookeeper.data.Stat;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

public class AuthToolTest extends SolrCloudTestCase {
  private Path dir;

  @BeforeClass
  public static void setupCluster() throws Exception {
    configureCluster(1)
        .addConfig(
            "config", TEST_PATH().resolve("configsets").resolve("cloud-minimal").resolve("conf"))
        .configure();
  }

  @Override
  @Before
  public void setUp() throws Exception {
    super.setUp();
    dir = createTempDir("AuthToolTest").toAbsolutePath();
    // Reset ZK security state before each test to avoid interference between tests
    if (cluster.getZkClient().exists("/security.json")) {
      cluster.getZkClient().setData("/security.json", "{}".getBytes(StandardCharsets.UTF_8));
    }
  }

  @Override
  @After
  public void tearDown() throws Exception {
    super.tearDown();
    if (null != dir) {
      PathUtils.deleteDirectory(dir);
      dir = null;
    }
  }

  protected int runTool(String[] args, Class<? extends ToolBase> clazz) throws Exception {
    return CLITestHelper.runTool(args, clazz);
  }

  @Test
  public void testEnableAuth() throws Exception {
    Path solrIncludeFile = Files.createFile(dir.resolve("solrIncludeFile.txt"));
    String[] args = {
      "auth",
      "enable",
      "-z",
      cluster.getZkClient().getZkServerAddress(),
      "--auth-conf-dir",
      dir.toAbsolutePath().toString(),
      "--solr-include-file",
      solrIncludeFile.toAbsolutePath().toString(),
      "--credentials",
      "solr:solrRocks",
      "--block-unknown",
      "true"
    };
    assertEquals(0, runTool(args, AuthTool.class));
    var config =
        new ObjectMapper().readTree(cluster.getZkClient().getData("/security.json", null, null));
    assertEquals(2, config.get("formatVersion").asInt());
    assertEquals("solr.MultiAuthPlugin", config.at("/authentication/class").asText());
    assertTrue(config.at("/authentication/schemes/0/blockUnknown").asBoolean());
    assertTrue(config.at("/authentication/schemes/0/credentials/solr").isTextual());
    assertTrue(config.at("/authorization/schemes/0/user-role/solr").isArray());
  }

  @Test
  public void testEnableAuthUsesLegacyFormatWithoutCapability() throws Exception {
    var zk = cluster.getZkClient();
    var liveNodes = zk.getChildren("/live_nodes", null);
    assertEquals(1, liveNodes.size());
    String livePath = "/live_nodes/" + liveNodes.getFirst();
    byte[] original = zk.getData(livePath, null, null);
    var mapper = new ObjectMapper();
    var registration = (ObjectNode) mapper.readTree(original);
    registration.remove(LIVE_NODE_SECURITY_CONFIG_VERSIONS);
    zk.setData(livePath, mapper.writeValueAsBytes(registration));
    try {
      Path includeFile = Files.createFile(dir.resolve("legacyEnableInclude.txt"));
      String[] args = {
        "auth", "enable", "--zk-host", zk.getZkServerAddress(),
        "--auth-conf-dir", dir.toString(), "--solr-include-file", includeFile.toString(),
        "--credentials", "solr:solrRocks"
      };
      assertEquals(0, runTool(args, AuthTool.class));
      var config = mapper.readTree(zk.getData("/security.json", null, null));
      assertFalse(config.has("formatVersion"));
      assertEquals("solr.BasicAuthPlugin", config.at("/authentication/class").asText());
      assertEquals("solr.RuleBasedAuthorizationPlugin", config.at("/authorization/class").asText());
    } finally {
      zk.setData(livePath, original);
    }
  }

  @Test
  public void testMigrateAuthPreservesConfigurationAndCanBeRetried() throws Exception {
    String hash = Sha256AuthenticationProvider.getSaltedHashedValue("legacy-password");
    String legacy =
        """
        {
          "authentication": {
            "class": "org.apache.solr.security.BasicAuthPlugin",
            "blockUnknown": false,
            "forwardCredentials": true,
            "realm": "operators",
            "credentials": {"operator": "%s"},
            "": {"v": 1}
          },
          "authorization": {
            "class": "solr.RuleBasedAuthorizationPlugin",
            "user-role": {"operator": "admin"},
            "permissions": [
              {"name": "security-edit", "role": "admin", "id": "kept-id"},
              {"name": "health", "role": null}
            ]
          }
        }
        """
            .formatted(hash);
    var zk = cluster.getZkClient();
    zk.makePath("/security.json", legacy.getBytes(StandardCharsets.UTF_8), false);
    Path includeFile = Files.createFile(dir.resolve("migrateInclude.txt"));
    String[] args = {
      "auth",
      "migrate",
      "--zk-host",
      zk.getZkServerAddress(),
      "--auth-conf-dir",
      dir.toString(),
      "--solr-include-file",
      includeFile.toString()
    };

    assertEquals(0, runTool(args, AuthTool.class));
    var version = new Stat();
    byte[] migrated = zk.getData("/security.json", null, version);
    var mapper = new ObjectMapper();
    var config = mapper.readTree(migrated);
    var before = mapper.readTree(legacy);
    assertEquals(2, config.get("formatVersion").asInt());
    assertEquals("basic", config.at("/authentication/schemes/0/scheme").asText());
    for (String key : new String[] {"blockUnknown", "forwardCredentials", "realm", "credentials"}) {
      assertEquals(
          before.at("/authentication/" + key), config.at("/authentication/schemes/0/" + key));
    }
    assertEquals(before.at("/authorization/permissions"), config.at("/authorization/permissions"));
    assertEquals(
        before.at("/authorization/user-role"), config.at("/authorization/schemes/0/user-role"));
    assertEquals(version.getVersion(), config.at("/authentication//v").asInt());
    assertEquals(version.getVersion(), config.at("/authorization//v").asInt());

    assertEquals(0, runTool(args, AuthTool.class));
    var retried = new Stat();
    assertArrayEquals(migrated, zk.getData("/security.json", null, retried));
    assertEquals(version.getVersion(), retried.getVersion());
  }

  @Test
  public void testMigrationRejectsUnsupportedVersion() {
    byte[] config =
        """
        {
          "formatVersion": 3,
          "authentication": {"class": "solr.BasicAuthPlugin"},
          "authorization": {"class": "solr.RuleBasedAuthorizationPlugin"}
        }
        """
            .getBytes(StandardCharsets.UTF_8);
    expectThrows(
        IllegalArgumentException.class, () -> AuthTool.migrateBasicSecurityConfig(config, 2));
  }

  @Test
  public void testEnableAuthRejectsUsernameEqualPassword() throws Exception {
    Path solrIncludeFile = Files.createFile(dir.resolve("solrIncludeFile2.txt"));
    String[] args = {
      "auth",
      "enable",
      "-z",
      cluster.getZkClient().getZkServerAddress(),
      "--auth-conf-dir",
      dir.toAbsolutePath().toString(),
      "--solr-include-file",
      solrIncludeFile.toAbsolutePath().toString(),
      "--credentials",
      "solr:solr"
    };
    assertNotEquals(0, runTool(args, AuthTool.class));
  }

  @Test
  public void testEnableAuthAllowsUsernameEqualPasswordWithEscapeHatch() throws Exception {
    System.setProperty(Sha256AuthenticationProvider.ALLOW_USER_AS_PASSWORD_PROP, "true");
    try {
      Path solrIncludeFile = Files.createFile(dir.resolve("solrIncludeFile3.txt"));
      String[] args = {
        "auth",
        "enable",
        "-z",
        cluster.getZkClient().getZkServerAddress(),
        "--auth-conf-dir",
        dir.toAbsolutePath().toString(),
        "--solr-include-file",
        solrIncludeFile.toAbsolutePath().toString(),
        "--credentials",
        "solr:solr"
      };
      assertEquals(0, runTool(args, AuthTool.class));
    } finally {
      System.clearProperty(Sha256AuthenticationProvider.ALLOW_USER_AS_PASSWORD_PROP);
    }
  }
}
