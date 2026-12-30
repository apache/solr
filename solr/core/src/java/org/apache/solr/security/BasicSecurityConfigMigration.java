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

import static org.apache.solr.common.cloud.ZkStateReader.LIVE_NODES_ZKNODE;
import static org.apache.solr.common.cloud.ZkStateReader.LIVE_NODE_SECURITY_CONFIG_VERSIONS;
import static org.apache.solr.common.cloud.ZkStateReader.SOLR_SECURITY_CONF_PATH;

import java.io.IOException;
import java.lang.invoke.MethodHandles;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import org.apache.solr.cloud.ZkController;
import org.apache.solr.common.cloud.SolrZkClient;
import org.apache.solr.common.cloud.SolrZkClient.CuratorOpBuilder;
import org.apache.solr.common.util.EnvUtils;
import org.apache.solr.common.util.Utils;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.data.Stat;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Converts a {@code security.json} between the legacy {@link BasicAuthPlugin} and {@link
 * RuleBasedAuthorizationPlugin} pair and MultiAuth format version 2 with a single {@code basic}
 * scheme.
 *
 * <p>The forward conversion happens automatically when a node starts: in SolrCloud once every live
 * node supports the new format ({@link #migrateIfClusterReady(SolrZkClient)}), otherwise for the
 * file in {@code SOLR_HOME} ({@link #migrateFile(Path)}). The reverse, for a SolrCloud downgrade,
 * is {@code bin/solr auth rollback}.
 */
public final class BasicSecurityConfigMigration {

  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

  private static final int MAX_ATTEMPTS = 3;

  /**
   * Root property {@code bin/solr auth rollback} sets so that upgraded nodes restarting during a
   * downgrade do not migrate the configuration again. Remove it to migrate after upgrading again.
   */
  public static final String PROPERTY_SKIP_MIGRATION = "skipFormatMigration";

  private BasicSecurityConfigMigration() {}

  /**
   * Converts a legacy Basic {@code security.json} to MultiAuth format version 2 once every live
   * node advertises support for it. Each node calls this after registering as live, so the last
   * node of a rolling upgrade performs the conversion.
   *
   * <p>Older nodes cannot rejoin afterwards, because a node refuses to start below the lowest
   * version in the cluster. When downgrades are enabled ({@code solr.cloud.downgrade.enabled}) that
   * guard is off, so this does nothing.
   *
   * @return whether this call converted the configuration
   */
  public static boolean migrateIfClusterReady(SolrZkClient zkClient)
      throws KeeperException, InterruptedException {
    if (EnvUtils.getPropertyAsBool(ZkController.DOWNGRADE_ENABLED_PROP, false)) {
      return false;
    }
    for (int attempt = 1; attempt <= MAX_ATTEMPTS; attempt++) {
      try {
        return tryMigrate(zkClient);
      } catch (KeeperException.BadVersionException | KeeperException.NoNodeException e) {
        // security.json or a node registration changed between the read and the write.
        if (log.isDebugEnabled()) {
          log.debug("security.json migration attempt {} lost a race; retrying", attempt, e);
        }
      }
    }
    log.warn(
        "Could not migrate security.json to MultiAuth format version 2 after {} attempts; the next"
            + " node to start will retry",
        MAX_ATTEMPTS);
    return false;
  }

  /**
   * Converts a legacy Basic {@code security.json} file, as a standalone or user-managed node reads
   * from {@code SOLR_HOME}, to MultiAuth format version 2 in place, first copying the original to
   * {@code security.json.legacy}.
   *
   * @return whether the file was converted
   */
  public static boolean migrateFile(Path securityJson) throws IOException {
    if (!Files.exists(securityJson)) {
      return false;
    }
    byte[] existing = Files.readAllBytes(securityJson);
    Map<String, Object> migrated;
    try {
      // A local file has no ZooKeeper version; edits number it from 0.
      migrated = migrateBasicSecurityConfig(existing, 0);
    } catch (RuntimeException e) {
      // Not a legacy Basic configuration, or not valid JSON, which loading it will report.
      return false;
    }
    if (migrated == null) {
      return false;
    }
    // Write through a symlink, so a file managed elsewhere stays linked.
    Path target = securityJson.toRealPath();
    Path backup = target.resolveSibling(target.getFileName() + ".legacy");
    if (!Files.exists(backup)) {
      Files.copy(target, backup);
    }
    byte[] bytes = Utils.toJSON(migrated);
    Path temp = target.resolveSibling(target.getFileName() + ".migrating");
    try {
      Files.write(temp, bytes);
      try {
        Files.move(
            temp, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
      } catch (IOException e) {
        // A file bind-mounted into a container cannot be replaced, only rewritten.
        Files.write(target, bytes);
      }
    } finally {
      Files.deleteIfExists(temp);
    }
    log.info(
        "Migrated {} to MultiAuth format version 2, keeping the original as {}", target, backup);
    return true;
  }

  private static boolean tryMigrate(SolrZkClient zkClient)
      throws KeeperException, InterruptedException {
    var stat = new Stat();
    byte[] existing;
    try {
      existing = zkClient.getData(SOLR_SECURITY_CONF_PATH, null, stat);
    } catch (KeeperException.NoNodeException e) {
      return false;
    }
    Map<String, Object> migrated;
    try {
      migrated = migrateBasicSecurityConfig(existing, stat.getVersion() + 1);
    } catch (IllegalArgumentException e) {
      // Not a legacy Basic configuration, so there is nothing to migrate.
      return false;
    }
    if (migrated == null) {
      return false;
    }

    var operations = new ArrayList<CuratorOpBuilder>();
    List<String> liveNodes = zkClient.getChildren(LIVE_NODES_ZKNODE, null);
    for (String node : liveNodes) {
      String path = LIVE_NODES_ZKNODE + "/" + node;
      var registration = new Stat();
      if (!advertisesMultiAuth(zkClient.getData(path, null, registration))) {
        return false;
      }
      operations.add(op -> op.check().withVersion(registration.getVersion()).forPath(path));
    }
    byte[] bytes = Utils.toJSON(migrated);
    operations.add(
        op -> op.setData().withVersion(stat.getVersion()).forPath(SOLR_SECURITY_CONF_PATH, bytes));
    zkClient.multi(operations);

    log.info("Migrated security.json to MultiAuth format version 2");
    var unconfirmed = nodesWithoutMultiAuthSupport(zkClient, Set.copyOf(liveNodes));
    if (!unconfirmed.isEmpty()) {
      log.warn(
          "Nodes {} joined during the security.json migration without support for MultiAuth"
              + " format version 2 and cannot load it. Stop them, or run 'bin/solr auth rollback'.",
          unconfirmed);
    }
    return true;
  }

  /** Live nodes not in {@code checked} whose registration lacks MultiAuth support. */
  public static Set<String> nodesWithoutMultiAuthSupport(SolrZkClient zkClient, Set<String> checked)
      throws KeeperException, InterruptedException {
    var unconfirmed = new TreeSet<String>();
    List<String> liveNodes;
    try {
      liveNodes = zkClient.getChildren(LIVE_NODES_ZKNODE, null);
    } catch (KeeperException.NoNodeException e) {
      return unconfirmed;
    }
    for (String node : liveNodes) {
      if (checked.contains(node)) {
        continue;
      }
      try {
        if (!advertisesMultiAuth(zkClient.getData(LIVE_NODES_ZKNODE + "/" + node, null, null))) {
          unconfirmed.add(node);
        }
      } catch (KeeperException.NoNodeException e) {
        // The node left again.
      }
    }
    return unconfirmed;
  }

  private static boolean advertisesMultiAuth(byte[] registration) {
    return registration != null
        && registration.length > 0
        && Utils.fromJSON(registration) instanceof Map<?, ?> props
        && props.get(LIVE_NODE_SECURITY_CONFIG_VERSIONS) instanceof List<?> versions
        && versions.stream()
            .anyMatch(v -> isConfigFormat(v, MultiAuthPlugin.SECURITY_CONFIG_FORMAT_VERSION));
  }

  /** The parsed root, authentication and authorization sections of a security.json. */
  private record SecuritySections(Map<?, ?> config, Map<?, ?> authn, Map<?, ?> authz) {
    static SecuritySections parse(byte[] existing, String operation) {
      if (!(Utils.fromJSON(existing) instanceof Map<?, ?> config)
          || !(config.get("authentication") instanceof Map<?, ?> authn)
          || !(config.get("authorization") instanceof Map<?, ?> authz)) {
        throw new IllegalArgumentException(
            operation + " requires both authentication and authorization.");
      }
      Object formatVersion = config.get(MultiAuthPlugin.PROPERTY_FORMAT_VERSION);
      if (formatVersion != null
          && !isConfigFormat(formatVersion, 1)
          && !isConfigFormat(formatVersion, MultiAuthPlugin.SECURITY_CONFIG_FORMAT_VERSION)) {
        throw new IllegalArgumentException(
            operation
                + " does not support "
                + MultiAuthPlugin.PROPERTY_FORMAT_VERSION
                + " "
                + Utils.toJSONString(formatVersion)
                + "; expected 1 or 2.");
      }
      return new SecuritySections(config, authn, authz);
    }

    Object formatVersion() {
      return config.get(MultiAuthPlugin.PROPERTY_FORMAT_VERSION);
    }

    boolean isLegacyFormat() {
      return formatVersion() == null || isConfigFormat(formatVersion(), 1);
    }

    boolean isLegacyBasic() {
      return isLegacyFormat()
          && hasPlugin(authn, BasicAuthPlugin.class)
          && hasPlugin(authz, RuleBasedAuthorizationPlugin.class);
    }

    boolean hasMultiAuthPlugins() {
      return hasPlugin(authn, MultiAuthPlugin.class)
          && hasPlugin(authz, MultiAuthRuleBasedAuthorizationPlugin.class);
    }
  }

  /**
   * Converts the supported legacy plugin pair and preserves other root properties. Returns {@code
   * null} for a configuration that already uses MultiAuth, or that {@code bin/solr auth rollback}
   * marked with {@link #PROPERTY_SKIP_MIGRATION}.
   */
  @SuppressWarnings("unchecked")
  public static Map<String, Object> migrateBasicSecurityConfig(byte[] existing, int nextVersion) {
    var sections = SecuritySections.parse(existing, "Migration");
    if (Boolean.parseBoolean(String.valueOf(sections.config().get(PROPERTY_SKIP_MIGRATION)))) {
      return null;
    }
    if (sections.hasMultiAuthPlugins()) {
      return null;
    }
    if (!sections.isLegacyBasic()
        || sections.authn().containsKey(MultiAuthPlugin.PROPERTY_SCHEME)
        || sections.authz().containsKey(MultiAuthPlugin.PROPERTY_SCHEME)) {
      throw new IllegalArgumentException(
          "Migration supports legacy BasicAuthPlugin and RuleBasedAuthorizationPlugin"
              + " configurations.");
    }

    var authnScheme = new LinkedHashMap<String, Object>((Map<String, Object>) sections.authn());
    var authzScheme = new LinkedHashMap<String, Object>((Map<String, Object>) sections.authz());
    authnScheme.putIfAbsent(BasicAuthPlugin.PROPERTY_REALM, "solr");
    // Permissions are shared by all schemes, so they stay on the wrapper.
    Object permissions = authzScheme.remove("permissions");
    var migrated = new LinkedHashMap<String, Object>((Map<String, Object>) sections.config());
    migrated.put(
        MultiAuthPlugin.PROPERTY_FORMAT_VERSION, MultiAuthPlugin.SECURITY_CONFIG_FORMAT_VERSION);
    migrated.put(
        "authentication", wrapBasicScheme(authnScheme, MultiAuthPlugin.class, nextVersion));
    var authz =
        wrapBasicScheme(authzScheme, MultiAuthRuleBasedAuthorizationPlugin.class, nextVersion);
    if (permissions != null) {
      authz.put("permissions", permissions);
    }
    migrated.put("authorization", authz);
    return migrated;
  }

  /**
   * Converts the current policy to legacy Basic before older nodes are restarted, marking it with
   * {@link #PROPERTY_SKIP_MIGRATION}. Returns {@code null} when older versions can already read the
   * configuration: legacy Basic, or unversioned MultiAuth with several schemes.
   */
  @SuppressWarnings("unchecked")
  public static Map<String, Object> rollbackBasicSecurityConfig(byte[] existing, int nextVersion) {
    var sections = SecuritySections.parse(existing, "Rollback");
    if (sections.isLegacyBasic()
        || (sections.isLegacyFormat()
            && sections.hasMultiAuthPlugins()
            && schemeCount(sections.authn()) > 1
            && schemeCount(sections.authz()) > 1)) {
      return null;
    }
    if (!sections.hasMultiAuthPlugins()) {
      throw new IllegalArgumentException(
          "Rollback requires a single-Basic MultiAuth configuration.");
    }

    var authn = unwrapBasicScheme(sections.authn(), BasicAuthPlugin.class, Set.of(), nextVersion);
    var authz =
        unwrapBasicScheme(
            sections.authz(),
            RuleBasedAuthorizationPlugin.class,
            Set.of("permissions"),
            nextVersion);
    var rolledBack = new LinkedHashMap<String, Object>((Map<String, Object>) sections.config());
    rolledBack.remove(MultiAuthPlugin.PROPERTY_FORMAT_VERSION);
    rolledBack.put(PROPERTY_SKIP_MIGRATION, true);
    rolledBack.put("authentication", authn);
    rolledBack.put("authorization", authz);
    return rolledBack;
  }

  /**
   * The single Basic scheme of a MultiAuth section, unwrapped, with the wrapper's {@code
   * sharedKeys} (such as authorization's {@code permissions}) carried over.
   */
  @SuppressWarnings("unchecked")
  private static Map<String, Object> unwrapBasicScheme(
      Map<?, ?> wrapper, Class<?> type, Set<String> sharedKeys, int nextVersion) {
    var supportedKeys = new HashSet<String>(sharedKeys);
    supportedKeys.addAll(List.of("class", MultiAuthPlugin.PROPERTY_SCHEMES, ""));
    var scheme =
        MultiAuthPlugin.hasSingleBasicScheme(wrapper)
            ? (Map<String, Object>)
                ((List<?>) wrapper.get(MultiAuthPlugin.PROPERTY_SCHEMES)).getFirst()
            : null;
    if (scheme == null
        || !supportedKeys.containsAll(wrapper.keySet())
        || !hasPlugin(scheme, type)
        || scheme.containsKey("")
        || sharedKeys.stream().anyMatch(scheme::containsKey)) {
      throw new IllegalArgumentException(
          "Rollback requires a single Basic scheme without additional wrapper settings.");
    }
    var result = new LinkedHashMap<String, Object>(scheme);
    result.remove(MultiAuthPlugin.PROPERTY_SCHEME);
    result.put("", securitySectionRevision(wrapper.get(""), nextVersion));
    for (String key : sharedKeys) {
      if (wrapper.containsKey(key)) {
        result.put(key, wrapper.get(key));
      }
    }
    return result;
  }

  private static int schemeCount(Map<?, ?> section) {
    return section.get(MultiAuthPlugin.PROPERTY_SCHEMES) instanceof List<?> schemes
        ? schemes.size()
        : 0;
  }

  private static boolean isConfigFormat(Object version, int expected) {
    return Integer.valueOf(expected).equals(version) || Long.valueOf(expected).equals(version);
  }

  private static boolean hasPlugin(Map<?, ?> section, Class<?> type) {
    Object name = section.get("class");
    return type.getName().equals(name)
        || type.getSimpleName().equals(name)
        || ("solr." + type.getSimpleName()).equals(name);
  }

  private static Map<String, Object> wrapBasicScheme(
      Map<String, Object> scheme, Class<?> wrapperType, int nextVersion) {
    var revision = securitySectionRevision(scheme.remove(""), nextVersion);
    scheme.put(MultiAuthPlugin.PROPERTY_SCHEME, MultiAuthPlugin.BASIC_SCHEME);
    var wrapper = new LinkedHashMap<String, Object>();
    wrapper.put("class", "solr." + wrapperType.getSimpleName());
    wrapper.put(MultiAuthPlugin.PROPERTY_SCHEMES, List.of(scheme));
    wrapper.put("", revision);
    return wrapper;
  }

  @SuppressWarnings("unchecked")
  private static Map<String, Object> securitySectionRevision(Object metadata, int nextVersion) {
    var revision = new LinkedHashMap<String, Object>();
    if (metadata instanceof Map<?, ?> map) {
      revision.putAll((Map<String, Object>) map);
    }
    revision.put("v", nextVersion);
    return revision;
  }
}
