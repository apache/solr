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
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.apache.commons.io.file.PathUtils;
import org.apache.curator.framework.AuthInfo;
import org.apache.solr.cloud.SolrCloudTestCase;
import org.apache.solr.common.cloud.DefaultZkCredentialsProvider;
import org.apache.solr.common.cloud.SolrZkClient;
import org.apache.solr.common.util.TimeSource;
import org.apache.solr.common.util.Utils;
import org.apache.solr.security.BasicSecurityConfigMigration;
import org.apache.solr.security.MultiAuthPlugin;
import org.apache.solr.security.MultiAuthRuleBasedAuthorizationPlugin;
import org.apache.solr.security.Sha256AuthenticationProvider;
import org.apache.solr.util.TimeOut;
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
        BasicSecurityConfigMigration.rollbackBasicSecurityConfig(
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
                  BasicSecurityConfigMigration.migrateBasicSecurityConfig(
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
  public void testMigrationWaitsUntilEveryNodeSupportsIt() throws Exception {
    var zk = cluster.getZkClient();
    byte[] legacy = LEGACY_BASIC_POLICY.getBytes(StandardCharsets.UTF_8);
    zk.makePath(SOLR_SECURITY_CONF_PATH, legacy, false);
    withoutMultiAuthSupport(
        node -> {
          assertFalse(BasicSecurityConfigMigration.migrateIfClusterReady(zk));
          assertArrayEquals(legacy, zk.getData(SOLR_SECURITY_CONF_PATH, null, null));
        });
  }

  /** A node that starts into a cluster where every node supports format version 2 migrates. */
  @Test
  public void testNodeStartMigratesLegacyConfig() throws Exception {
    var zk = cluster.getZkClient();
    // A node will not start with a Basic policy that has no users.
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
    zk.makePath(SOLR_SECURITY_CONF_PATH, legacy.getBytes(StandardCharsets.UTF_8), false);
    var jetty = cluster.stopJettySolrRunner(0);
    cluster.waitForJettyToStop(jetty);
    cluster.startJettySolrRunner(jetty, true);
    cluster.waitForAllNodes(30);
    var migrated = new ObjectMapper().readTree(zk.getData(SOLR_SECURITY_CONF_PATH, null, null));
    assertEquals(2, migrated.path("formatVersion").asInt());
    assertEquals("solr.MultiAuthPlugin", migrated.at("/authentication/class").asText());
    var cores = jetty.getCoreContainer();
    new TimeOut(30, TimeUnit.SECONDS, TimeSource.NANO_TIME)
        .waitFor(
            "Restarted node did not load the migrated security plugins",
            () ->
                cores.getAuthenticationPlugin() instanceof MultiAuthPlugin
                    && cores.getAuthorizationPlugin()
                        instanceof MultiAuthRuleBasedAuthorizationPlugin);
  }

  @Test
  public void testMigrationSkippedWhenDowngradesAreEnabled() throws Exception {
    var zk = cluster.getZkClient();
    byte[] legacy = LEGACY_BASIC_POLICY.getBytes(StandardCharsets.UTF_8);
    zk.makePath(SOLR_SECURITY_CONF_PATH, legacy, false);
    System.setProperty("solr.cloud.downgrade.enabled", "true");
    try {
      assertFalse(BasicSecurityConfigMigration.migrateIfClusterReady(zk));
      assertArrayEquals(legacy, zk.getData(SOLR_SECURITY_CONF_PATH, null, null));
    } finally {
      System.clearProperty("solr.cloud.downgrade.enabled");
    }
  }

  @Test
  public void testMigrationPreservesConfigurationAndRunsOnce() throws Exception {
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
    assertTrue(BasicSecurityConfigMigration.migrateIfClusterReady(zk));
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

    assertFalse(BasicSecurityConfigMigration.migrateIfClusterReady(zk));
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
    assertTrue(after.path(BasicSecurityConfigMigration.PROPERTY_SKIP_MIGRATION).asBoolean());
    assertFalse(BasicSecurityConfigMigration.migrateIfClusterReady(zk));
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
  public void testMigrationLeavesExistingMultiAuthUnchanged() throws Exception {
    var zk = cluster.getZkClient();
    var versionedPolicy =
        BasicSecurityConfigMigration.migrateBasicSecurityConfig(
            LEGACY_BASIC_POLICY.getBytes(StandardCharsets.UTF_8), 1);
    byte[] versioned = Utils.toJSON(versionedPolicy);
    zk.makePath(SOLR_SECURITY_CONF_PATH, versioned, false);
    assertFalse(BasicSecurityConfigMigration.migrateIfClusterReady(zk));
    assertArrayEquals(versioned, zk.getData(SOLR_SECURITY_CONF_PATH, null, null));

    versionedPolicy.remove("formatVersion");
    byte[] unversioned = Utils.toJSON(versionedPolicy);
    var unchanged = zk.setData(SOLR_SECURITY_CONF_PATH, unversioned);
    assertFalse(BasicSecurityConfigMigration.migrateIfClusterReady(zk));
    var observed = new Stat();
    assertArrayEquals(unversioned, zk.getData(SOLR_SECURITY_CONF_PATH, null, observed));
    assertEquals(unchanged.getVersion(), observed.getVersion());
  }

  @Test
  public void testRollbackLeavesUnversionedMultiSchemeMultiAuthAlone() {
    byte[] config =
        """
        {
          "authentication": {"class": "solr.MultiAuthPlugin", "schemes": [
            {"scheme": "basic", "class": "solr.BasicAuthPlugin", "credentials": {}},
            {"scheme": "other", "class": "solr.BasicAuthPlugin", "credentials": {}}]},
          "authorization": {"class": "solr.MultiAuthRuleBasedAuthorizationPlugin", "schemes": [
            {"scheme": "basic", "class": "solr.RuleBasedAuthorizationPlugin"},
            {"scheme": "other", "class": "solr.RuleBasedAuthorizationPlugin"}]}
        }
        """
            .getBytes(StandardCharsets.UTF_8);
    assertNull(BasicSecurityConfigMigration.rollbackBasicSecurityConfig(config, 2));
  }

  @Test
  public void testRollbackAcceptsUnversionedSingleBasicMultiAuth() {
    var unversioned =
        BasicSecurityConfigMigration.migrateBasicSecurityConfig(
            LEGACY_BASIC_POLICY.getBytes(StandardCharsets.UTF_8), 1);
    unversioned.remove("formatVersion");
    var rolledBack =
        BasicSecurityConfigMigration.rollbackBasicSecurityConfig(Utils.toJSON(unversioned), 2);
    assertNotNull(rolledBack);
    assertEquals(
        "solr.BasicAuthPlugin", ((Map<?, ?>) rolledBack.get("authentication")).get("class"));
    assertFalse(rolledBack.containsKey("formatVersion"));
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
            KeeperException.NoAuthException.class,
            () -> BasicSecurityConfigMigration.migrateIfClusterReady(reader));
        assertArrayEquals(legacy, reader.getData(SOLR_SECURITY_CONF_PATH, null, null));
        assertTrue(BasicSecurityConfigMigration.migrateIfClusterReady(writer));
        byte[] migrated = reader.getData(SOLR_SECURITY_CONF_PATH, null, null);
        var mapper = new ObjectMapper();
        assertEquals(2, mapper.readTree(migrated).path("formatVersion").asInt());
        assertEquals(policyAcl, writer.getACL(SOLR_SECURITY_CONF_PATH, new Stat()));

        expectThrows(
            KeeperException.NoAuthException.class, () -> AuthTool.rollbackBasicAuth(reader));
        assertArrayEquals(migrated, reader.getData(SOLR_SECURITY_CONF_PATH, null, null));
        AuthTool.rollbackBasicAuth(writer);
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
  public void testWithoutSecurityJson() throws Exception {
    // Use an empty chroot so we don't delete the running node's watched security.json.
    var server = cluster.getZkServer();
    String chroot = "/without-security";
    server.ensurePathExists(chroot);
    try (var zk = new SolrZkClient.Builder().withUrl(server.getZkAddress(chroot)).build()) {
      assertFalse(zk.exists(SOLR_SECURITY_CONF_PATH));
      assertFalse(BasicSecurityConfigMigration.migrateIfClusterReady(zk));
      var e = expectThrows(IllegalArgumentException.class, () -> AuthTool.rollbackBasicAuth(zk));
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
  public void testNodesWithoutSupportAreReported() throws Exception {
    var zk = cluster.getZkClient();
    assertTrue(BasicSecurityConfigMigration.nodesWithoutMultiAuthSupport(zk, Set.of()).isEmpty());
    withoutMultiAuthSupport(
        node -> {
          assertEquals(
              Set.of(node),
              BasicSecurityConfigMigration.nodesWithoutMultiAuthSupport(zk, Set.of()));
          assertTrue(
              BasicSecurityConfigMigration.nodesWithoutMultiAuthSupport(zk, Set.of(node))
                  .isEmpty());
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
    var rolledBack = BasicSecurityConfigMigration.rollbackBasicSecurityConfig(config, 2);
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
        IllegalArgumentException.class,
        () -> BasicSecurityConfigMigration.migrateBasicSecurityConfig(config, 2));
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
            IllegalArgumentException.class,
            () -> BasicSecurityConfigMigration.migrateBasicSecurityConfig(config, 2));
    assertTrue(migrate.getMessage(), migrate.getMessage().contains("formatVersion \"2\""));
    var rollback =
        expectThrows(
            IllegalArgumentException.class,
            () -> BasicSecurityConfigMigration.rollbackBasicSecurityConfig(config, 2));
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
