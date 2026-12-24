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

import java.util.Collection;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.util.CommandOperation;
import org.apache.solr.common.util.StrUtils;
import org.apache.solr.handler.admin.SecurityConfHandler;
import org.apache.solr.security.MultiAuthPlugin;

/**
 * Resolves the optional {@code scheme} parameter of the user and role APIs.
 *
 * <p>A scheme is required when the plugin is a multi-scheme one (MultiAuthPlugin or
 * MultiAuthRuleBasedAuthorizationPlugin) with more than one scheme, defaults to the only scheme
 * when there is one, and must be omitted for other plugins. A resolved scheme is therefore non-null
 * exactly when the plugin is multi-scheme.
 */
final class SecuritySchemes {
  private SecuritySchemes() {}

  /**
   * Validates {@code scheme} against whether the plugin is multi-scheme, and returns it. A missing
   * scheme defaults to the only one listed in {@code section}, the stored plugin configuration.
   */
  static String resolve(String scheme, boolean multiScheme, Map<String, Object> section) {
    if (multiScheme
        && StrUtils.isBlank(scheme)
        && section != null
        && section.get(MultiAuthPlugin.PROPERTY_SCHEMES) instanceof List<?> schemes
        && schemes.size() == 1
        && schemes.getFirst() instanceof Map<?, ?> only
        && only.get(MultiAuthPlugin.PROPERTY_SCHEME) instanceof String name) {
      return name;
    }
    if (multiScheme && StrUtils.isBlank(scheme)) {
      throw new SolrException(
          SolrException.ErrorCode.BAD_REQUEST,
          "Missing required parameter 'scheme'; the configured plugin has multiple schemes");
    }
    if (!multiScheme && scheme != null) {
      throw new SolrException(
          SolrException.ErrorCode.BAD_REQUEST,
          "Parameter 'scheme' only applies when the configured plugin has multiple schemes");
    }
    return scheme;
  }

  /** Wraps the command data in the scheme map that multi-scheme plugins expect. */
  static CommandOperation command(String name, String scheme, Object data) {
    return scheme == null
        ? new CommandOperation(name, data)
        : new CommandOperation(name, Map.of(scheme.toLowerCase(Locale.ROOT), data));
  }

  /**
   * Reads the plugin configuration for {@code scheme} from the given {@code security.json} section,
   * bypassing the ZooKeeper cache so that reads observe completed writes. Returns null if absent.
   */
  @SuppressWarnings("unchecked")
  static Map<String, Object> fetchPluginConfig(
      SecurityConfHandler securityConfHandler, String section, String scheme) {
    Map<String, Object> conf =
        (Map<String, Object>) securityConfHandler.getSecurityConfig(true).getData().get(section);
    if (conf == null || scheme == null) {
      return conf;
    }
    Object schemes = conf.get(MultiAuthPlugin.PROPERTY_SCHEMES);
    if (schemes instanceof Collection<?> schemeList) {
      for (Object s : schemeList) {
        if (s instanceof Map<?, ?> schemeConf
            && scheme.equalsIgnoreCase(
                String.valueOf(schemeConf.get(MultiAuthPlugin.PROPERTY_SCHEME)))) {
          return (Map<String, Object>) schemeConf;
        }
      }
    }
    return null;
  }

  /** Reads a map-valued key of the plugin configuration for {@code scheme}, or an empty map. */
  @SuppressWarnings("unchecked")
  static Map<String, Object> fetchPluginMap(
      SecurityConfHandler securityConfHandler, String section, String scheme, String key) {
    Map<String, Object> pluginConf = fetchPluginConfig(securityConfHandler, section, scheme);
    Object value = pluginConf == null ? null : pluginConf.get(key);
    return value == null ? Map.of() : (Map<String, Object>) value;
  }
}
