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

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.solr.common.util.Utils;

/**
 * Converts a {@code security.json} between the legacy {@link BasicAuthPlugin} and {@link
 * RuleBasedAuthorizationPlugin} pair and MultiAuth format version 2 with a single {@code basic}
 * scheme.
 *
 * <p>SolrCloud operators can invoke conversion explicitly with the auth CLI.
 */
public final class BasicSecurityConfigMigration {

  /** Marks a rollback for nodes that support automatic format migration. */
  public static final String PROPERTY_SKIP_MIGRATION = "skipFormatMigration";

  private BasicSecurityConfigMigration() {}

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
   * null} for a configuration that already uses MultiAuth.
   */
  @SuppressWarnings("unchecked")
  public static Map<String, Object> migrateBasicSecurityConfig(byte[] existing, int nextVersion) {
    var sections = SecuritySections.parse(existing, "Migration");
    boolean current =
        isConfigFormat(sections.formatVersion(), MultiAuthPlugin.SECURITY_CONFIG_FORMAT_VERSION);
    if ((sections.isLegacyFormat() || current) && sections.hasMultiAuthPlugins()) {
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
    var migrated = new LinkedHashMap<String, Object>((Map<String, Object>) sections.config());
    migrated.remove(PROPERTY_SKIP_MIGRATION);
    migrated.put(
        MultiAuthPlugin.PROPERTY_FORMAT_VERSION, MultiAuthPlugin.SECURITY_CONFIG_FORMAT_VERSION);
    migrated.put(
        "authentication", wrapBasicScheme(authnScheme, MultiAuthPlugin.class, nextVersion));
    var authz =
        wrapBasicScheme(authzScheme, MultiAuthRuleBasedAuthorizationPlugin.class, nextVersion);
    if (authzScheme.containsKey("permissions")) {
      authz.put("permissions", authzScheme.remove("permissions"));
    }
    migrated.put("authorization", authz);
    return migrated;
  }

  /** Converts the current policy to legacy Basic before older nodes are restarted. */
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

    var authn = unwrapBasicScheme(sections.authn(), BasicAuthPlugin.class, false, nextVersion);
    var authz =
        unwrapBasicScheme(sections.authz(), RuleBasedAuthorizationPlugin.class, true, nextVersion);
    if (sections.authz().containsKey("permissions")) {
      authz.put("permissions", sections.authz().get("permissions"));
    }
    var rolledBack = new LinkedHashMap<String, Object>((Map<String, Object>) sections.config());
    rolledBack.remove(MultiAuthPlugin.PROPERTY_FORMAT_VERSION);
    rolledBack.put(PROPERTY_SKIP_MIGRATION, true);
    rolledBack.put("authentication", authn);
    rolledBack.put("authorization", authz);
    return rolledBack;
  }

  @SuppressWarnings("unchecked")
  private static Map<String, Object> unwrapBasicScheme(
      Map<?, ?> wrapper, Class<?> type, boolean authz, int nextVersion) {
    var supportedKeys =
        authz
            ? Set.of("class", MultiAuthPlugin.PROPERTY_SCHEMES, "", "permissions")
            : Set.of("class", MultiAuthPlugin.PROPERTY_SCHEMES, "");
    if (!supportedKeys.containsAll(wrapper.keySet())
        || !MultiAuthPlugin.hasSingleBasicScheme(wrapper)) {
      throw new IllegalArgumentException(
          "Rollback requires a single Basic scheme without additional wrapper settings.");
    }
    var scheme =
        (Map<String, Object>) ((List<?>) wrapper.get(MultiAuthPlugin.PROPERTY_SCHEMES)).getFirst();
    if (!hasPlugin(scheme, type)
        || scheme.containsKey("")
        || (authz && scheme.containsKey("permissions"))) {
      throw new IllegalArgumentException(
          "Rollback requires a single Basic scheme without additional wrapper settings.");
    }
    var result = new LinkedHashMap<String, Object>(scheme);
    result.remove(MultiAuthPlugin.PROPERTY_SCHEME);
    result.put("", securitySectionRevision(wrapper.get(""), nextVersion));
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
