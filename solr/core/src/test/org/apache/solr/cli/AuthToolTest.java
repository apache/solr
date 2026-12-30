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
import static org.apache.solr.common.cloud.ZkStateReader.SOLR_SECURITY_CONF_PATH;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import org.apache.commons.io.file.PathUtils;
import org.apache.curator.framework.AuthInfo;
import org.apache.solr.cloud.SolrCloudTestCase;
import org.apache.solr.common.cloud.DefaultZkCredentialsProvider;
import org.apache.solr.common.cloud.SolrZkClient;
import org.apache.solr.common.cloud.SolrZkClient.CuratorOpBuilder;
import org.apache.solr.common.util.Utils;
import org.apache.solr.security.Sha256AuthenticationProvider;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.ZooDefs;
import org.apache.zookeeper.data.ACL;
import org.apache.zookeeper.data.Id;
import org.apache.zookeeper.data.Stat;
import org.apache.zookeeper.server.auth.DigestAuthenticationProvider;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

public class AuthToolTest extends SolrCloudTestCase {
  private static final String LEGACY_BASIC_POLICY =
      """
      {
        "authentication": {"class": "solr.BasicAuthPlugin", "credentials": {}},
        "authorization": {"class": "solr.RuleBasedAuthorizationPlugin", "user-role": {}}
      }
      """;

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
  public void testNodeStartLeavesLegacyConfigurationUntilExplicitMigration() throws Exception {
    var zk = cluster.getZkClient();
    String legacy =
        String.format(
            Locale.ROOT,
            """
            {
              "authentication": {"class": "solr.BasicAuthPlugin", "blockUnknown": false,
                "credentials": {"operator": "%s"}},
              "authorization": {"class": "solr.RuleBasedAuthorizationPlugin",
                "user-role": {"operator": "admin"}}
            }
            """,
            Sha256AuthenticationProvider.getSaltedHashedValue("operator-password"));
    byte[] original = legacy.getBytes(StandardCharsets.UTF_8);
    zk.makePath(SOLR_SECURITY_CONF_PATH, original, false);
    var jetty = cluster.stopJettySolrRunner(0);
    cluster.waitForJettyToStop(jetty);
    cluster.startJettySolrRunner(jetty, true);
    cluster.waitForAllNodes(30);
    assertArrayEquals(original, zk.getData(SOLR_SECURITY_CONF_PATH, null, null));
    AuthTool.convertBasicAuth(zk, false, true);
    var migrated = new ObjectMapper().readTree(zk.getData(SOLR_SECURITY_CONF_PATH, null, null));
    assertEquals(2, migrated.path("formatVersion").asInt());
  }

  @Test
  public void testEnableAuthWritesFormatVersion2OnUpgradedCluster() throws Exception {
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
    var version = new Stat();
    var config =
        new ObjectMapper().readTree(cluster.getZkClient().getData("/security.json", null, version));
    assertEquals(2, config.get("formatVersion").asInt());
    assertEquals("solr.MultiAuthPlugin", config.at("/authentication/class").asText());
    assertEquals(
        "solr.MultiAuthRuleBasedAuthorizationPlugin", config.at("/authorization/class").asText());
    assertEquals("basic", config.at("/authentication/schemes/0/scheme").asText());
    assertTrue(config.at("/authentication/schemes/0/blockUnknown").asBoolean());
    assertTrue(config.at("/authentication/schemes/0/credentials/solr").isTextual());
    assertTrue(config.at("/authorization/schemes/0/user-role/solr").isArray());
    assertTrue(config.at("/authorization/permissions").isArray());
    assertNotNull(
        "The rollback must accept what enable writes",
        AuthTool.rollbackBasicSecurityConfig(
            cluster.getZkClient().getData("/security.json", null, null), 1));
  }

  private interface NodeAction {
    void run(String node) throws Exception;
  }

  /** Runs {@code action} while the live node does not advertise format version 2 support. */
  private static void withoutMultiAuthSupport(NodeAction action) throws Exception {
    var zk = cluster.getZkClient();
    String node = zk.getChildren("/live_nodes", null).getFirst();
    String livePath = "/live_nodes/" + node;
    byte[] original = zk.getData(livePath, null, null);
    var mapper = new ObjectMapper();
    var registration = (ObjectNode) mapper.readTree(original);
    registration.remove(LIVE_NODE_SECURITY_CONFIG_VERSIONS);
    zk.setData(livePath, mapper.writeValueAsBytes(registration));
    try {
      action.run(node);
    } finally {
      zk.setData(livePath, original);
    }
  }

  @Test
  public void testEnableAuthRefusesWhileNodesLackSupport() throws Exception {
    var zk = cluster.getZkClient();
    zk.makePath(SOLR_SECURITY_CONF_PATH, "{}".getBytes(StandardCharsets.UTF_8), false);
    withoutMultiAuthSupport(
        node -> {
          byte[] policy =
              Utils.toJSON(
                  AuthTool.migrateBasicSecurityConfig(
                      LEGACY_BASIC_POLICY.getBytes(StandardCharsets.UTF_8), 1));
          var e =
              expectThrows(
                  IllegalStateException.class,
                  () -> AuthTool.installBasicSecurityConfig(zk, policy));
          assertTrue(e.getMessage(), e.getMessage().contains(node));
          assertTrue(e.getMessage(), e.getMessage().contains("Finish upgrading the cluster"));
          assertEquals(
              "{}",
              new String(zk.getData(SOLR_SECURITY_CONF_PATH, null, null), StandardCharsets.UTF_8));
        });
  }

  @Test
  public void testMigrationWriteRejectsChangedRegistration() throws Exception {
    var zk = cluster.getZkClient();
    var liveNodes = zk.getChildren("/live_nodes", null);
    assertEquals(1, liveNodes.size());
    String livePath = "/live_nodes/" + liveNodes.getFirst();
    byte[] original = zk.getData(livePath, null, null);
    var mapper = new ObjectMapper();
    var registration = (ObjectNode) mapper.readTree(original);
    assertTrue(registration.has(LIVE_NODE_SECURITY_CONFIG_VERSIONS));
    byte[] unchanged = "{}".getBytes(StandardCharsets.UTF_8);
    zk.makePath("/security.json", unchanged, false);
    var stat = new Stat();
    zk.getData("/security.json", null, stat);

    var operations = new ArrayList<CuratorOpBuilder>();
    AuthTool.addMultiAuthReadinessChecks(zk, operations);
    operations.add(
        op ->
            op.setData()
                .withVersion(stat.getVersion())
                .forPath(
                    "/security.json", "{\"formatVersion\":2}".getBytes(StandardCharsets.UTF_8)));

    registration.remove(LIVE_NODE_SECURITY_CONFIG_VERSIONS);
    zk.setData(livePath, mapper.writeValueAsBytes(registration));
    try {
      expectThrows(KeeperException.BadVersionException.class, () -> zk.multi(operations));
      assertArrayEquals(unchanged, zk.getData("/security.json", null, null));
    } finally {
      zk.setData(livePath, original);
    }
  }

  @Test
  public void testMigrateAuthPreservesConfigurationAndCanBeRetried() throws Exception {
    String hash = Sha256AuthenticationProvider.getSaltedHashedValue("legacy-password");
    String legacyTemplate =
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
        """;
    String legacy = String.format(Locale.ROOT, legacyTemplate, hash);
    var zk = cluster.getZkClient();
    zk.makePath("/security.json", legacy.getBytes(StandardCharsets.UTF_8), false);
    Path includeFile = Files.createFile(dir.resolve("migrateInclude.txt"));
    String[] args = {
      "auth",
      "migrate",
      "--confirm-upgraded",
      "--accept-non-basic-rejection",
      "--zk-host",
      zk.getZkServerAddress(),
      "--auth-conf-dir",
      dir.toString(),
      "--solr-include-file",
      includeFile.toString()
    };

    ArrayList<String> unconfirmed = new ArrayList<>(List.of(args));
    assertTrue(unconfirmed.remove("--confirm-upgraded"));
    assertNotEquals(0, runTool(unconfirmed.toArray(String[]::new), AuthTool.class));
    assertArrayEquals(
        legacy.getBytes(StandardCharsets.UTF_8), zk.getData("/security.json", null, null));

    ArrayList<String> unaccepted = new ArrayList<>(List.of(args));
    assertTrue(unaccepted.remove("--accept-non-basic-rejection"));
    assertNotEquals(0, runTool(unaccepted.toArray(String[]::new), AuthTool.class));
    assertArrayEquals(
        legacy.getBytes(StandardCharsets.UTF_8), zk.getData("/security.json", null, null));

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
  public void testRollbackWritesCurrentPolicyAndCanBeRetried() throws Exception {
    String rotatedHash = Sha256AuthenticationProvider.getSaltedHashedValue("rotated-password");
    String currentTemplate =
        """
        {
          "formatVersion": 2,
          "authentication": {
            "class": "solr.MultiAuthPlugin",
            "schemes": [{"scheme": "basic", "class": "solr.BasicAuthPlugin",
              "blockUnknown": true, "realm": "operators", "forwardCredentials": true,
              "credentials": {"operator": "%s"}}],
            "": {"v": 1}
          },
          "authorization": {
            "class": "solr.MultiAuthRuleBasedAuthorizationPlugin",
            "schemes": [{"scheme": "basic", "class": "solr.RuleBasedAuthorizationPlugin",
              "user-role": {"operator": "superadmin"}}],
            "permissions": [{"name": "security-edit", "role": "superadmin", "id": "kept-id"}]
          }
        }
        """;
    String current = String.format(Locale.ROOT, currentTemplate, rotatedHash);
    var zk = cluster.getZkClient();
    zk.makePath("/security.json", current.getBytes(StandardCharsets.UTF_8), false);
    String[] args = {
      "auth",
      "rollback",
      "--zk-host",
      zk.getZkServerAddress(),
      "--auth-conf-dir",
      dir.toString(),
      "--solr-include-file",
      dir.resolve("rollbackInclude.txt").toString()
    };

    assertEquals(0, runTool(args, AuthTool.class));
    var version = new Stat();
    byte[] rolledBack = zk.getData("/security.json", null, version);
    var mapper = new ObjectMapper();
    var before = mapper.readTree(current);
    var after = mapper.readTree(rolledBack);
    assertFalse(after.has("formatVersion"));
    assertEquals("solr.BasicAuthPlugin", after.at("/authentication/class").asText());
    assertEquals("solr.RuleBasedAuthorizationPlugin", after.at("/authorization/class").asText());
    for (String key : new String[] {"blockUnknown", "forwardCredentials", "realm", "credentials"}) {
      assertEquals(
          before.at("/authentication/schemes/0/" + key), after.at("/authentication/" + key));
    }
    assertEquals(
        before.at("/authorization/schemes/0/user-role"), after.at("/authorization/user-role"));
    assertEquals(before.at("/authorization/permissions"), after.at("/authorization/permissions"));
    assertEquals(version.getVersion(), after.at("/authentication//v").asInt());
    assertEquals(version.getVersion(), after.at("/authorization//v").asInt());

    assertEquals(0, runTool(args, AuthTool.class));
    var retried = new Stat();
    assertArrayEquals(rolledBack, zk.getData("/security.json", null, retried));
    assertEquals(version.getVersion(), retried.getVersion());
  }

  @Test
  public void testExistingMultiAuthReportsRollbackEligibility() throws Exception {
    var zk = cluster.getZkClient();
    var versionedPolicy =
        AuthTool.migrateBasicSecurityConfig(
            LEGACY_BASIC_POLICY.getBytes(StandardCharsets.UTF_8), 1);
    byte[] versioned = Utils.toJSON(versionedPolicy);
    zk.makePath(SOLR_SECURITY_CONF_PATH, versioned, false);
    assertTrue(AuthTool.convertBasicAuth(zk, false).contains("eligible for auth rollback"));
    assertArrayEquals(versioned, zk.getData(SOLR_SECURITY_CONF_PATH, null, null));

    versionedPolicy.remove("formatVersion");
    byte[] unversioned = Utils.toJSON(versionedPolicy);
    var unchanged = zk.setData(SOLR_SECURITY_CONF_PATH, unversioned);
    String message = AuthTool.convertBasicAuth(zk, false);
    assertTrue(message, message.contains("eligible for auth rollback"));
    var observed = new Stat();
    assertArrayEquals(unversioned, zk.getData(SOLR_SECURITY_CONF_PATH, null, observed));
    assertEquals(unchanged.getVersion(), observed.getVersion());
  }

  @Test
  public void testRollbackAcceptsUnversionedSingleBasicMultiAuth() {
    var unversioned =
        AuthTool.migrateBasicSecurityConfig(
            LEGACY_BASIC_POLICY.getBytes(StandardCharsets.UTF_8), 1);
    unversioned.remove("formatVersion");
    var rolledBack = AuthTool.rollbackBasicSecurityConfig(Utils.toJSON(unversioned), 2);
    assertNotNull(rolledBack);
    assertEquals(
        "solr.BasicAuthPlugin", ((Map<?, ?>) rolledBack.get("authentication")).get("class"));
    assertFalse(rolledBack.containsKey("formatVersion"));
  }

  @Test
  public void testMigrationWarnsWhenUnknownRequestsWereAllowed() throws Exception {
    String legacy =
        """
        {
          "authentication": {"class": "solr.BasicAuthPlugin", "blockUnknown": false, "credentials": {}},
          "authorization": {"class": "solr.RuleBasedAuthorizationPlugin", "user-role": {}}
        }
        """;
    var zk = cluster.getZkClient();
    zk.makePath(SOLR_SECURITY_CONF_PATH, legacy.getBytes(StandardCharsets.UTF_8), false);
    byte[] original = zk.getData(SOLR_SECURITY_CONF_PATH, null, null);
    var error =
        expectThrows(IllegalArgumentException.class, () -> AuthTool.convertBasicAuth(zk, false));
    assertTrue(error.getMessage(), error.getMessage().contains("--accept-non-basic-rejection"));
    assertArrayEquals(original, zk.getData(SOLR_SECURITY_CONF_PATH, null, null));
    String message = AuthTool.convertBasicAuth(zk, false, true);
    assertTrue(message, message.contains("WARNING: blockUnknown is false"));
  }

  @Test
  public void testMigrationAndRollbackRespectZooKeeperAcl() throws Exception {
    var zk = cluster.getZkClient();
    byte[] legacy = LEGACY_BASIC_POLICY.getBytes(StandardCharsets.UTF_8);
    zk.makePath(SOLR_SECURITY_CONF_PATH, legacy, false);
    var originalAcl = zk.getACL(SOLR_SECURITY_CONF_PATH, new Stat());
    String credentials = "policy-writer:fixture-password";
    var writerId = new Id("digest", DigestAuthenticationProvider.generateDigest(credentials));
    var policyAcl =
        List.of(
            new ACL(ZooDefs.Perms.ALL, writerId),
            new ACL(ZooDefs.Perms.READ, ZooDefs.Ids.ANYONE_ID_UNSAFE));
    try (var writer =
            new SolrZkClient.Builder()
                .withUrl(zk.getZkServerAddress())
                .withZkCredentialsProvider(
                    new DefaultZkCredentialsProvider(
                        List.of(
                            new AuthInfo("digest", credentials.getBytes(StandardCharsets.UTF_8)))))
                .build();
        var reader =
            new SolrZkClient.Builder()
                .withUrl(zk.getZkServerAddress())
                .withZkCredentialsProvider(new DefaultZkCredentialsProvider())
                .build()) {
      writer.setACL(SOLR_SECURITY_CONF_PATH, policyAcl);
      try {
        expectThrows(
            KeeperException.NoAuthException.class, () -> AuthTool.convertBasicAuth(reader, false));
        assertArrayEquals(legacy, reader.getData(SOLR_SECURITY_CONF_PATH, null, null));
        AuthTool.convertBasicAuth(writer, false);
        byte[] migrated = reader.getData(SOLR_SECURITY_CONF_PATH, null, null);
        var mapper = new ObjectMapper();
        assertEquals(2, mapper.readTree(migrated).path("formatVersion").asInt());
        assertEquals(policyAcl, writer.getACL(SOLR_SECURITY_CONF_PATH, new Stat()));

        expectThrows(
            KeeperException.NoAuthException.class, () -> AuthTool.convertBasicAuth(reader, true));
        assertArrayEquals(migrated, reader.getData(SOLR_SECURITY_CONF_PATH, null, null));
        AuthTool.convertBasicAuth(writer, true);
        var rolledBack = mapper.readTree(reader.getData(SOLR_SECURITY_CONF_PATH, null, null));
        assertFalse(rolledBack.has("formatVersion"));
        assertEquals("solr.BasicAuthPlugin", rolledBack.at("/authentication/class").asText());
        assertEquals(
            "solr.RuleBasedAuthorizationPlugin", rolledBack.at("/authorization/class").asText());
        assertEquals(policyAcl, writer.getACL(SOLR_SECURITY_CONF_PATH, new Stat()));
      } finally {
        writer.setACL(SOLR_SECURITY_CONF_PATH, originalAcl);
      }
    }
  }

  @Test
  public void testConvertWithoutSecurityJsonExplainsMissingConfig() throws Exception {
    var zk = cluster.getZkClient();
    if (zk.exists(SOLR_SECURITY_CONF_PATH)) {
      zk.delete(SOLR_SECURITY_CONF_PATH, -1);
    }
    for (boolean rollback : new boolean[] {false, true}) {
      var e =
          expectThrows(
              IllegalArgumentException.class, () -> AuthTool.convertBasicAuth(zk, rollback));
      assertTrue(e.getMessage(), e.getMessage().contains("No security.json exists"));
    }
  }

  @Test
  public void testEnableAuthOnSecuredClusterExplainsHowToDisable() throws Exception {
    var zk = cluster.getZkClient();
    byte[] existing = LEGACY_BASIC_POLICY.getBytes(StandardCharsets.UTF_8);
    zk.makePath(SOLR_SECURITY_CONF_PATH, existing, false);
    var e =
        expectThrows(IllegalStateException.class, () -> AuthTool.requireEmptySecurityConfig(zk));
    assertTrue(e.getMessage(), e.getMessage().contains("bin/solr auth disable"));
    assertTrue(e.getMessage(), e.getMessage().contains("solr.BasicAuthPlugin"));

    String[] args = {
      "auth",
      "enable",
      "-z",
      zk.getZkServerAddress(),
      "--auth-conf-dir",
      dir.toAbsolutePath().toString(),
      "--solr-include-file",
      Files.createFile(dir.resolve("securedInclude.txt")).toAbsolutePath().toString(),
      "--credentials",
      "solr:SolrRocks"
    };
    assertNotEquals(0, runTool(args, AuthTool.class));
    assertArrayEquals(existing, zk.getData(SOLR_SECURITY_CONF_PATH, null, null));
  }

  @Test
  public void testMigrationReportsNodesWithoutSupportAfterCheck() throws Exception {
    var zk = cluster.getZkClient();
    assertTrue(AuthTool.nodesWithoutMultiAuthSupport(zk, Set.of()).isEmpty());
    withoutMultiAuthSupport(
        node -> {
          assertEquals(Set.of(node), AuthTool.nodesWithoutMultiAuthSupport(zk, Set.of()));
          assertTrue(AuthTool.nodesWithoutMultiAuthSupport(zk, Set.of(node)).isEmpty());
        });
  }

  @Test
  public void testRollbackAcceptsMixedCaseBasicScheme() {
    byte[] config =
        """
        {
          "formatVersion": 2,
          "authentication": {
            "class": "solr.MultiAuthPlugin",
            "schemes": [{"scheme": "Basic", "class": "solr.BasicAuthPlugin", "credentials": {}}]
          },
          "authorization": {
            "class": "solr.MultiAuthRuleBasedAuthorizationPlugin",
            "schemes": [{"scheme": "Basic", "class": "solr.RuleBasedAuthorizationPlugin"}]
          }
        }
        """
            .getBytes(StandardCharsets.UTF_8);
    var rolledBack = AuthTool.rollbackBasicSecurityConfig(config, 2);
    assertNotNull(rolledBack);
    assertEquals(
        "solr.BasicAuthPlugin", ((Map<?, ?>) rolledBack.get("authentication")).get("class"));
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
  public void testUnrecognisedFormatVersionIsNamed() {
    byte[] config =
        """
        {
          "formatVersion": "2",
          "authentication": {"class": "solr.MultiAuthPlugin", "schemes": []},
          "authorization": {"class": "solr.MultiAuthRuleBasedAuthorizationPlugin", "schemes": []}
        }
        """
            .getBytes(StandardCharsets.UTF_8);
    var migrate =
        expectThrows(
            IllegalArgumentException.class, () -> AuthTool.migrateBasicSecurityConfig(config, 2));
    assertTrue(migrate.getMessage(), migrate.getMessage().contains("formatVersion \"2\""));
    var rollback =
        expectThrows(
            IllegalArgumentException.class, () -> AuthTool.rollbackBasicSecurityConfig(config, 2));
    assertTrue(rollback.getMessage(), rollback.getMessage().contains("formatVersion \"2\""));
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
