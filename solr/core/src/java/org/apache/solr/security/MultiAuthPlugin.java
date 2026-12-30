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

import io.opentelemetry.api.common.Attributes;
import jakarta.servlet.FilterChain;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import org.apache.lucene.util.ResourceLoader;
import org.apache.solr.api.AnnotatedApi;
import org.apache.solr.api.Api;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.SolrException.ErrorCode;
import org.apache.solr.common.SpecProvider;
import org.apache.solr.common.util.CommandOperation;
import org.apache.solr.common.util.StrUtils;
import org.apache.solr.common.util.ValidatingJsonMap;
import org.apache.solr.core.CoreContainer;
import org.apache.solr.handler.admin.api.ModifyMultiPluginAuthConfigAPI;
import org.apache.solr.metrics.SolrMetricsContext;
import org.eclipse.jetty.client.Request;
import org.eclipse.jetty.http.HttpHeader;

/**
 * Authentication plugin that supports multiple Authorization schemes, such as Bearer and Basic. The
 * impl simply delegates to one of Solr's other AuthenticationPlugins, such as the BasicAuthPlugin
 * or JWTAuthPlugin.
 *
 * @lucene.experimental
 */
public class MultiAuthPlugin extends AuthenticationPlugin
    implements ConfigEditablePlugin, SpecProvider {
  public static final int SECURITY_CONFIG_FORMAT_VERSION = 2;
  public static final String PROPERTY_FORMAT_VERSION = "formatVersion";
  public static final String BASIC_SCHEME = "basic";
  public static final String PROPERTY_SCHEMES = "schemes";
  public static final String PROPERTY_SCHEME = "scheme";
  public static final String AUTHORIZATION_HEADER = "Authorization";

  private static final ThreadLocal<AuthenticationPlugin> pluginInRequest = new ThreadLocal<>();
  private static final String UNKNOWN_SCHEME = "";

  private final Map<String, AuthenticationPlugin> pluginMap = new LinkedHashMap<>();
  private final Map<String, String> schemePluginClasses = new LinkedHashMap<>();
  private List<String> challenges = List.of();
  private List<String> browserChallenges = List.of();
  private final Map<String, String> realms = new LinkedHashMap<>();
  private final ResourceLoader loader;
  // the first of our plugins that allows anonymous requests
  private AuthenticationPlugin allowsUnknown = null;

  // Get the loader from the CoreContainer so we can load the sub-plugins, such as the
  // BasicAuthPlugin for Basic
  public MultiAuthPlugin(CoreContainer cc) {
    this.loader = cc.getResourceLoader();
  }

  @SuppressWarnings({"unchecked"})
  static boolean applyEditCommandToSchemePlugin(
      String scheme,
      ConfigEditablePlugin plugin,
      CommandOperation c,
      Map<String, Object> latestConf) {
    boolean madeChanges = false;
    // Send in the config for the plugin only
    Map<String, Object> latestPluginConf = null;
    int updateAt = -1;
    List<Map<String, Object>> schemes =
        (List<Map<String, Object>>) latestConf.get(PROPERTY_SCHEMES);
    // last match wins, like pluginMap when two names differ only by case
    for (int i = 0; i < schemes.size(); i++) {
      Map<String, Object> schemeConfig = schemes.get(i);
      if (scheme.equalsIgnoreCase((String) schemeConfig.get(PROPERTY_SCHEME))) {
        latestPluginConf = withoutScheme(schemeConfig);
        updateAt = i; // for updating
      }
    }

    // shouldn't happen
    if (latestPluginConf == null) {
      throw new SolrException(
          ErrorCode.BAD_REQUEST, "Config for scheme '" + scheme + "' not found!");
    }

    Map<String, Object> updated = plugin.edit(latestPluginConf, List.of(c));
    if (updated != null) {
      madeChanges = true;
      schemes.set(
          updateAt, withScheme((String) schemes.get(updateAt).get(PROPERTY_SCHEME), updated));
    }

    return madeChanges;
  }

  /** Whether {@code config} wraps exactly one scheme, named {@value #BASIC_SCHEME}. */
  public static boolean hasSingleBasicScheme(Map<?, ?> config) {
    return config.get(PROPERTY_SCHEMES) instanceof List<?> schemes
        && schemes.size() == 1
        && schemes.getFirst() instanceof Map<?, ?> scheme
        && scheme.get(PROPERTY_SCHEME) instanceof String name
        && BASIC_SCHEME.equalsIgnoreCase(name);
  }

  /** Refuse to route an edit through scheme plugins from a different configuration. */
  static void requireCurrentSchemePlugins(Map<String, String> loaded, Map<String, Object> config) {
    Map<String, String> current = new LinkedHashMap<>();
    if (config.get(PROPERTY_SCHEMES) instanceof List<?> schemes) {
      for (Object entry : schemes) {
        if (!(entry instanceof Map<?, ?> scheme)
            || !(scheme.get(PROPERTY_SCHEME) instanceof String name)
            || !(scheme.get("class") instanceof String className)) {
          throw new SolrException(
              ErrorCode.CONFLICT, "Security schemes changed. Retry the request.");
        }
        current.put(name.toLowerCase(Locale.ROOT), className);
      }
    }
    if (!loaded.equals(current)) {
      throw new SolrException(ErrorCode.CONFLICT, "Security schemes changed. Retry the request.");
    }
  }

  /**
   * Whether {@code config} wraps only a {@value #BASIC_SCHEME} scheme whose loaded plugin is a
   * {@code type}, so that edits may use the unwrapped legacy Basic payloads.
   */
  static boolean acceptsLegacyBasicEdits(
      Map<String, ?> pluginMap, Class<?> type, Map<?, ?> config) {
    return type.isInstance(pluginMap.get(BASIC_SCHEME)) && hasSingleBasicScheme(config);
  }

  static Map<String, Object> schemeEditData(CommandOperation command, boolean legacyBasic) {
    if (legacyBasic) {
      Object payload = command.getCommandData();
      boolean unwrapped =
          switch (command.name) {
            case "delete-user" -> payload instanceof String || payload instanceof List<?>;
            case "set-user", "set-property", "set-user-role" ->
                payload instanceof Map<?, ?> map
                    && map.values().stream().noneMatch(Map.class::isInstance);
            default -> false;
          };
      if (unwrapped) {
        return Map.of(BASIC_SCHEME, payload);
      }
    }
    return command.getDataMap();
  }

  private static Map<String, Object> withoutScheme(final Map<String, Object> data) {
    Map<String, Object> updatedData = new HashMap<>(data);
    updatedData.remove(PROPERTY_SCHEME);
    return updatedData;
  }

  private static Map<String, Object> withScheme(
      final String scheme, final Map<String, Object> data) {
    Map<String, Object> updatedData = new HashMap<>(data);
    updatedData.put(PROPERTY_SCHEME, scheme);
    return updatedData;
  }

  @Override
  @SuppressWarnings({"unchecked"})
  public void init(Map<String, Object> pluginConfig) {
    Object o = pluginConfig.get(PROPERTY_SCHEMES);
    if (!(o instanceof List)) {
      throw new SolrException(
          ErrorCode.SERVER_ERROR, "Invalid config: MultiAuthPlugin requires a list of schemes!");
    }

    List<Object> schemeList = (List<Object>) o;

    for (Object s : schemeList) {
      if (!(s instanceof Map)) {
        throw new SolrException(
            ErrorCode.SERVER_ERROR, "Invalid scheme config, expected JSON object but found: " + s);
      }
      initPluginForScheme((Map<String, Object>) s);
    }
    initChallenges();
  }

  protected void initPluginForScheme(Map<String, Object> schemeMap) {
    Map<String, Object> schemeConfig = new HashMap<>(schemeMap);

    String scheme = (String) schemeConfig.remove(PROPERTY_SCHEME);
    if (StrUtils.isNullOrEmpty(scheme)) {
      throw new SolrException(
          ErrorCode.SERVER_ERROR, "'scheme' is a required attribute: " + schemeMap);
    }

    String clazz = (String) schemeConfig.remove("class");
    if (StrUtils.isNullOrEmpty(clazz)) {
      throw new SolrException(
          ErrorCode.SERVER_ERROR, "'class' is a required attribute: " + schemeMap);
    }

    String realm = (String) schemeConfig.remove("realm");
    if (!StrUtils.isNullOrEmpty(realm)) {
      realms.put(scheme.toLowerCase(Locale.ROOT), realm);
    }

    AuthenticationPlugin pluginForScheme = loader.newInstance(clazz, AuthenticationPlugin.class);
    if (realm != null && pluginForScheme instanceof BasicAuthPlugin) {
      schemeConfig.put(BasicAuthPlugin.PROPERTY_REALM, realm);
    }
    pluginForScheme.init(schemeConfig);
    pluginMap.put(scheme.toLowerCase(Locale.ROOT), pluginForScheme);
    schemePluginClasses.put(scheme.toLowerCase(Locale.ROOT), clazz);

    if (allowsUnknown == null) {
      if (!Boolean.parseBoolean(String.valueOf(schemeConfig.getOrDefault("blockUnknown", true)))) {
        // plugin allows anonymous requests, so we'll send any non-AJAX requests without an
        // authorization header to it
        allowsUnknown = pluginForScheme;
      }
    }
  }

  /**
   * Builds one challenge per scheme. Browser scripts get the {@code basic} scheme announced as
   * {@code xBasic}, so they can show their own sign-in form instead of the browser's prompt.
   */
  private void initChallenges() {
    var plain = new ArrayList<String>();
    var browser = new ArrayList<String>();
    pluginMap.forEach(
        (scheme, plugin) -> {
          String realm = realms.get(scheme);
          String realmStr = realm == null ? "" : " realm=\"" + realm + "\"";
          plain.add(scheme + realmStr);
          boolean basic = BASIC_SCHEME.equals(scheme) && plugin instanceof BasicAuthPlugin;
          browser.add((basic ? BasicAuthPlugin.BROWSER_SCHEME : scheme) + realmStr);
        });
    challenges = List.copyOf(plain);
    browserChallenges = List.copyOf(browser);
  }

  private void addWWWAuthenticateHeaders(HttpServletRequest request, HttpServletResponse response) {
    var selected =
        BasicAuthPlugin.suppressesBrowserPrompt(request) ? browserChallenges : challenges;
    for (String challenge : selected) {
      response.addHeader(HttpHeader.WWW_AUTHENTICATE.asString(), challenge);
    }
  }

  /** Returns the configured plugins keyed by lower-case scheme name, in configuration order. */
  public Map<String, AuthenticationPlugin> getSchemePlugins() {
    return Collections.unmodifiableMap(pluginMap);
  }

  /** Returns the plugin configured for the given scheme, or null. */
  public AuthenticationPlugin getPlugin(String scheme) {
    return pluginMap.get(scheme.toLowerCase(Locale.ROOT));
  }

  @Override
  public void initializeMetrics(SolrMetricsContext parentContext, Attributes attributes) {
    // The schemes record the outcome counters, so they need the same attributes as this plugin.
    for (AuthenticationPlugin plugin : pluginMap.values()) {
      plugin.initializeMetrics(parentContext, attributes);
    }
    super.initializeMetrics(parentContext, attributes);
  }

  private String getSchemeFromAuthHeader(final String authHeader) {
    final int firstSpace = authHeader.indexOf(' ');
    return (firstSpace != -1)
        ? authHeader.substring(0, firstSpace).toLowerCase(Locale.ROOT)
        : UNKNOWN_SCHEME;
  }

  @Override
  public boolean doAuthenticate(
      HttpServletRequest request, HttpServletResponse response, FilterChain filterChain)
      throws Exception {
    if (pluginMap.size() == 1 && pluginMap.containsKey(BASIC_SCHEME)) {
      // A lone basic scheme is transparent: its plugin handles every request as it would on its
      // own, exactly like legacy Basic. A lone xBasic scheme keeps MultiAuth's xBasic challenge.
      final AuthenticationPlugin plugin = pluginMap.get(BASIC_SCHEME);
      pluginInRequest.set(plugin);
      return plugin.doAuthenticate(request, response, filterChain);
    }

    final String authHeader = request.getHeader(AUTHORIZATION_HEADER);
    if (authHeader == null) {
      // no Authorization header but if it's an AJAX request, forward to the default scheme so it
      // can handle it otherwise, send to the first plugin that allows blockUnknown = false.
      // Other browser scripts (fetch) still get every scheme's challenge to choose from.
      final AuthenticationPlugin plugin =
          BasicAuthPlugin.isAjaxRequest(request)
              ? pluginMap.values().iterator().next()
              : allowsUnknown;
      boolean result = false;
      if (plugin != null) {
        pluginInRequest.set(plugin);
        result = plugin.doAuthenticate(request, response, filterChain);
      } else {
        numMissingCredentials.inc();
        addWWWAuthenticateHeaders(request, response);
        response.sendError(ErrorCode.UNAUTHORIZED.code, "No Authorization header");
      }
      return result;
    }

    final String scheme = getSchemeFromAuthHeader(authHeader);
    AuthenticationPlugin plugin = pluginMap.get(scheme);

    if (plugin == null && scheme.equalsIgnoreCase("basic")) {
      // In case no plugin found try looking up custom scheme xBasic when scheme is Basic, so that
      // clients that use "Basic ..." are resolved with plugin "xBasic ..." if configured
      plugin = pluginMap.get("x" + scheme);
    }

    if (plugin == null) {
      addWWWAuthenticateHeaders(request, response);
      response.sendError(
          ErrorCode.UNAUTHORIZED.code, "Authorization scheme '" + scheme + "' not supported!");
      return false;
    }

    pluginInRequest.set(plugin);
    return plugin.doAuthenticate(request, response, filterChain);
  }

  @Override
  public void close() throws IOException {
    IOException exc = null;
    for (AuthenticationPlugin plugin : pluginMap.values()) {
      try {
        plugin.close();
      } catch (IOException ioExc) {
        if (exc == null) {
          exc = ioExc;
        }
      }
    }

    if (exc != null) {
      throw exc;
    }
    super.close();
  }

  @Override
  public void closeRequest() {
    AuthenticationPlugin plugin = pluginInRequest.get();
    if (plugin != null) {
      plugin.closeRequest();
      pluginInRequest.remove();
    }
  }

  @Override
  protected boolean interceptInternodeRequest(Request request) {
    for (AuthenticationPlugin plugin : pluginMap.values()) {
      if (plugin.interceptInternodeRequest(request)) {
        return true; // first one to fire wins
      }
    }
    return false;
  }

  @Override
  public ValidatingJsonMap getSpec() {
    final List<Api> apis = AnnotatedApi.getApis(new ModifyMultiPluginAuthConfigAPI());
    return apis.get(0).getSpec();
  }

  @Override
  public Map<String, Object> edit(Map<String, Object> latestConf, List<CommandOperation> commands) {
    boolean madeChanges = false;
    requireCurrentSchemePlugins(schemePluginClasses, latestConf);
    boolean legacyBasic = acceptsLegacyBasicEdits(pluginMap, BasicAuthPlugin.class, latestConf);

    for (CommandOperation c : commands) {
      Map<String, Object> dataMap = schemeEditData(c, legacyBasic);
      // expect the "scheme" wrapper map around the actual command data
      if (dataMap == null || dataMap.size() != 1) {
        throw new SolrException(
            ErrorCode.BAD_REQUEST, "All edit commands must include a 'scheme' wrapper object!");
      }

      Map.Entry<String, Object> schemeEntry = dataMap.entrySet().iterator().next();
      final String scheme = schemeEntry.getKey().toLowerCase(Locale.ROOT);
      AuthenticationPlugin plugin = pluginMap.get(scheme);
      if (plugin == null) {
        throw new SolrException(
            ErrorCode.BAD_REQUEST,
            "No authentication plugin configured for the '" + scheme + "' scheme!");
      }
      if (!(plugin instanceof ConfigEditablePlugin)) {
        throw new SolrException(
            ErrorCode.BAD_REQUEST, "Plugin for scheme '" + scheme + "' is not editable!");
      }

      CommandOperation cmdForPlugin = new CommandOperation(c.name, schemeEntry.getValue());
      if (applyEditCommandToSchemePlugin(
          scheme, (ConfigEditablePlugin) plugin, cmdForPlugin, latestConf)) {
        madeChanges = true;
      }
      // copy over any errors from the cloned command
      for (String err : cmdForPlugin.getErrors()) {
        c.addError(err);
      }
    }

    return madeChanges ? latestConf : null;
  }
}
