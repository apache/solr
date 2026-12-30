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

import static org.apache.solr.common.cloud.ZkStateReader.COLLECTIONS_ZKNODE;
import static org.apache.solr.common.cloud.ZkStateReader.LIVE_NODES_ZKNODE;
import static org.apache.solr.common.cloud.ZkStateReader.LIVE_NODE_SECURITY_CONFIG_VERSIONS;
import static org.apache.solr.common.cloud.ZkStateReader.SOLR_SECURITY_CONF_PATH;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.Console;
import java.io.IOException;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.apache.commons.cli.CommandLine;
import org.apache.commons.cli.Option;
import org.apache.commons.cli.Options;
import org.apache.lucene.util.Constants;
import org.apache.solr.client.solrj.impl.SolrZkClientTimeout;
import org.apache.solr.common.cloud.Replica;
import org.apache.solr.common.cloud.SolrZkClient;
import org.apache.solr.common.cloud.SolrZkClient.CuratorOpBuilder;
import org.apache.solr.common.cloud.ZkStateReader;
import org.apache.solr.common.util.EnvUtils;
import org.apache.solr.common.util.Utils;
import org.apache.solr.core.SolrCore;
import org.apache.solr.security.BasicAuthPlugin;
import org.apache.solr.security.MultiAuthPlugin;
import org.apache.solr.security.MultiAuthRuleBasedAuthorizationPlugin;
import org.apache.solr.security.RuleBasedAuthorizationPlugin;
import org.apache.solr.security.Sha256AuthenticationProvider;
import org.apache.zookeeper.CreateMode;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.data.Stat;

/** Supports auth command in the bin/solr script. */
@SuppressWarnings("UnnecessarilyFullyQualified")
@picocli.CommandLine.Command(
    name = "auth",
    description =
        "Enables or disables authentication, or converts a SolrCloud Basic configuration between"
            + " legacy Basic and MultiAuth.",
    exitCodeListHeading = "%nExit Codes:%n",
    exitCodeList = {
      "0:The requested authentication operation completed successfully.",
      "1:The authentication operation failed. Check the output for details."
    },
    footerHeading = "%nExamples:%n",
    footer = {
      "  # Enable basic authentication with the given credentials",
      "  bin/solr auth enable --type basicAuth --credentials solr:SolrRocks",
      "",
      "  # Enable basic authentication, prompting for credentials",
      "  bin/solr auth enable --type basicAuth --prompt true",
      "",
      "  # Disable authentication",
      "  bin/solr auth disable",
      "",
      "  # Migrate after upgrading all SolrCloud nodes and blocking older nodes from joining",
      "  bin/solr auth migrate --confirm-upgraded --zk-host localhost:2181",
      "",
      "  # Convert the current security configuration before downgrading",
      "  bin/solr auth rollback --zk-host localhost:2181"
    })
public class AuthTool extends ToolBase {

  private static final String CONFIRM_UPGRADED_DESCRIPTION =
      "Confirm all SolrCloud nodes are upgraded and older nodes are prevented from joining during migration.";

  private static final Option CONFIRM_UPGRADED_OPTION =
      Option.builder().longOpt("confirm-upgraded").desc(CONFIRM_UPGRADED_DESCRIPTION).get();

  private static final String ACCEPT_NON_BASIC_REJECTION_DESCRIPTION =
      "Accept that non-Basic Authorization headers are rejected after migration when blockUnknown is false.";

  private static final Option ACCEPT_NON_BASIC_REJECTION_OPTION =
      Option.builder()
          .longOpt("accept-non-basic-rejection")
          .desc(ACCEPT_NON_BASIC_REJECTION_DESCRIPTION)
          .get();

  private static final Option TYPE_OPTION =
      Option.builder()
          .longOpt("type")
          .hasArg()
          .desc(
              "The authentication mechanism to enable (currently only basicAuth). Defaults to 'basicAuth'.")
          .get();

  private static final Option PROMPT_OPTION =
      Option.builder()
          .longOpt("prompt")
          .hasArg()
          .type(Boolean.class)
          .desc(
              "Prompts the user to provide the credentials. Use either --credentials or --prompt, not both.")
          .get();

  private static final Option BLOCK_UNKNOWN_OPTION =
      Option.builder()
          .longOpt("block-unknown")
          .desc("Blocks all access for unknown users (requires authentication for all endpoints).")
          .hasArg()
          .argName("true|false")
          .type(Boolean.class)
          .get();

  private static final Option SOLR_INCLUDE_FILE_OPTION =
      Option.builder()
          .longOpt("solr-include-file")
          .hasArg()
          .argName("FILE")
          .required()
          .desc(
              "The Solr include file which contains overridable environment variables for configuring Solr configurations.  Defaults to solr.in."
                  + (CLIUtils.isWindows() ? ".cmd" : ".sh"))
          .get();

  private static final Option UPDATE_INCLUDE_FILE_OPTION =
      Option.builder()
          .longOpt("update-include-file-only")
          .desc(
              "Only update the solr.in.sh or solr.in.cmd file, and skip actual enabling/disabling"
                  + " authentication (i.e. don't update security.json).")
          .hasArg()
          .type(Boolean.class)
          .get();

  private static final Option AUTH_CONF_DIR_OPTION =
      Option.builder()
          .longOpt("auth-conf-dir")
          .hasArg()
          .argName("FILE")
          .required()
          .desc(
              "This is where any authentication related configuration files, if any, would be placed.  Defaults to $SOLR_HOME.")
          .get();

  /**
   * Parameters for the auth sub-commands, independent of the command line parser.
   *
   * @param zkHost resolved ZooKeeper connection string, or null if {@code updateIncludeFileOnly} is
   *     set or the connection string could not be resolved
   */
  record AuthParams(
      boolean prompt,
      String credentials,
      String blockUnknown,
      boolean updateIncludeFileOnly,
      String solrIncludeFile,
      String authConfDir,
      boolean zkHostSpecified,
      String zkHost,
      boolean confirmUpgraded,
      boolean acceptNonBasicRejection) {}

  // --- picocli fields ---

  @picocli.CommandLine.Parameters(
      index = "0",
      arity = "1",
      paramLabel = "enable|disable|migrate|rollback",
      description = "Whether to enable, disable, migrate, or roll back authentication.")
  private String authCommand;

  @picocli.CommandLine.Option(
      names = {"--confirm-upgraded"},
      description = CONFIRM_UPGRADED_DESCRIPTION)
  private boolean confirmUpgraded;

  @picocli.CommandLine.Option(
      names = {"--accept-non-basic-rejection"},
      description = ACCEPT_NON_BASIC_REJECTION_DESCRIPTION)
  private boolean acceptNonBasicRejection;

  @picocli.CommandLine.Option(
      names = {"--type"},
      paramLabel = "TYPE",
      defaultValue = "basicAuth",
      description =
          "The authentication mechanism to enable (currently only basicAuth). Defaults to 'basicAuth'.")
  private String type;

  @picocli.CommandLine.Option(
      names = {"--prompt"},
      paramLabel = "true|false",
      description =
          "Prompts the user to provide the credentials. Use either --credentials or --prompt, not both.")
  private String promptOption;

  @picocli.CommandLine.Option(
      names = {"--block-unknown"},
      paramLabel = "true|false",
      description =
          "Blocks all access for unknown users (requires authentication for all endpoints).")
  private String blockUnknown;

  @picocli.CommandLine.Option(
      names = {"--solr-include-file"},
      paramLabel = "FILE",
      required = true,
      // Supplied by bin/solr from SOLR_INCLUDE; hidden since a user-supplied duplicate is rejected.
      hidden = true,
      description =
          "The Solr include file which contains overridable environment variables for configuring Solr configurations. Defaults to solr.in.sh or solr.in.cmd.")
  private String solrIncludeFile;

  @picocli.CommandLine.Option(
      names = {"--update-include-file-only"},
      paramLabel = "true|false",
      description =
          "Only update the solr.in.sh or solr.in.cmd file, and skip actual enabling/disabling"
              + " authentication (i.e. don't update security.json).")
  private String updateIncludeFileOnly;

  @picocli.CommandLine.Option(
      names = {"--auth-conf-dir"},
      paramLabel = "DIR",
      required = true,
      description =
          "This is where any authentication related configuration files, if any, would be placed. Defaults to $SOLR_HOME.")
  private String authConfDir;

  @picocli.CommandLine.Mixin ZkConnectionOptions zkOpts;

  public AuthTool() {
    this(new DefaultToolRuntime());
  }

  public AuthTool(ToolRuntime runtime) {
    super(runtime);
  }

  @Override
  public String getName() {
    return "auth";
  }

  @Override
  public String getUsage() {
    return """

      bin/solr auth enable [--type basicAuth] --credentials user:pass [--block-unknown <true|false>] [--update-include-file-only <true|false>] [-v]
      bin/solr auth enable [--type basicAuth] --prompt <true|false> [--block-unknown <true|false>] [--update-include-file-only <true|false>] [-v]
      bin/solr auth disable [--update-include-file-only <true|false>] [-v]
      bin/solr auth migrate --confirm-upgraded --zk-host <HOST> [--accept-non-basic-rejection] [-v]
      bin/solr auth rollback --zk-host <HOST> [-v]
    """;
  }

  @Override
  public String getHeader() {
    return """
    Enables or disables authentication, or converts a SolrCloud Basic configuration between legacy Basic and MultiAuth.

    List of options:\
    """;
  }

  List<String> authenticationVariables =
      Arrays.asList(
          "SOLR_AUTHENTICATION_CLIENT_BUILDER", "SOLR_AUTH_TYPE", "SOLR_AUTHENTICATION_OPTS");

  @Override
  public Options getOptions() {
    return super.getOptions()
        .addOption(TYPE_OPTION)
        .addOption(CONFIRM_UPGRADED_OPTION)
        .addOption(ACCEPT_NON_BASIC_REJECTION_OPTION)
        .addOption(PROMPT_OPTION)
        .addOption(BLOCK_UNKNOWN_OPTION)
        .addOption(SOLR_INCLUDE_FILE_OPTION)
        .addOption(UPDATE_INCLUDE_FILE_OPTION)
        .addOption(AUTH_CONF_DIR_OPTION)
        .addOption(CommonCLIOptions.CREDENTIALS_OPTION)
        .addOptionGroup(getConnectionOptions());
  }

  private void ensureArgumentIsValidBooleanIfPresent(String optionName, String value) {
    if (value != null && !"true".equalsIgnoreCase(value) && !"false".equalsIgnoreCase(value)) {
      echo("Argument [" + optionName + "] must be either true or false, but was [" + value + "]");
      runtime.exit(1);
    }
  }

  private void handleCommand(String cmd, AuthParams params) throws Exception {
    switch (cmd) {
      case "enable" -> enableBasicAuth(params);
      case "disable" -> disableBasicAuth(params);
      case "migrate" -> convertBasicAuth(params, false);
      case "rollback" -> convertBasicAuth(params, true);
      default -> {
        CLIO.out("Valid auth commands are: enable, disable, migrate, rollback.");
        runtime.exit(1);
      }
    }
  }

  private void enableBasicAuth(AuthParams params) throws Exception {
    if (!params.prompt() && params.credentials() == null) {
      CLIO.out("Option --credentials or --prompt is required with enable.");
      runtime.exit(1);
    } else if (!params.prompt() && !params.credentials().contains(":")) {
      CLIO.out("Option --credentials is not in correct format.");
      runtime.exit(1);
    }

    String zkHost = params.zkHost();

    if (!params.updateIncludeFileOnly()) {
      if (zkHost == null) {
        printZkHostError(params.zkHostSpecified());
        runtime.exit(1);
      }

      try (SolrZkClient zkClient = zkClient(zkHost)) {
        requireEmptySecurityConfig(zkClient);
        requireMultiAuthSupport(zkClient);
      } catch (IllegalStateException e) {
        CLIO.out(e.getMessage());
        runtime.exit(1);
      }
    }

    String username, password;
    if (params.credentials() != null) {
      username = params.credentials().split(":")[0];
      password = params.credentials().split(":")[1];
    } else {
      Console console = System.console();
      // keep prompting until they've entered a non-empty username & password
      do {
        username = console.readLine("Enter username: ");
      } while (username == null || username.trim().isEmpty());
      username = username.trim();

      do {
        password = new String(console.readPassword("Enter password: "));
      } while (password.isEmpty());
    }

    if (username.equals(password)
        && !EnvUtils.getPropertyAsBool(
            Sha256AuthenticationProvider.ALLOW_USER_AS_PASSWORD_PROP, false)) {
      CLIO.err(
          "Error: username and password must not be identical."
              + " This credential would never authenticate.");
      runtime.exit(1);
    }

    String resourceName = "security.json";
    final URL resource = SolrCore.class.getClassLoader().getResource(resourceName);
    if (null == resource) {
      throw new IllegalArgumentException("invalid resource name: " + resourceName);
    }

    ObjectMapper mapper = new ObjectMapper();
    JsonNode securityJson1;
    try (var stream = resource.openStream()) {
      securityJson1 = mapper.readTree(stream);
    }
    // The template uses MultiAuth format version 2 with a single basic scheme.
    ObjectNode basicAuthentication =
        (ObjectNode) securityJson1.at("/authentication/" + MultiAuthPlugin.PROPERTY_SCHEMES + "/0");
    ObjectNode basicAuthorization =
        (ObjectNode) securityJson1.at("/authorization/" + MultiAuthPlugin.PROPERTY_SCHEMES + "/0");
    // Only override blockUnknown if explicitly passed; otherwise let the template decide
    if (params.blockUnknown() != null) {
      boolean blockUnknown = Boolean.parseBoolean(params.blockUnknown());
      basicAuthentication.put("blockUnknown", blockUnknown);
    }
    JsonNode credentialsNode = basicAuthentication.get("credentials");
    ((ObjectNode) credentialsNode)
        .put(username, Sha256AuthenticationProvider.getSaltedHashedValue(password));
    JsonNode userRoleNode = basicAuthorization.get("user-role");
    String[] predefinedRoles = {"superadmin", "admin", "search", "index"};
    ArrayNode rolesNode = mapper.createArrayNode();
    for (String role : predefinedRoles) {
      rolesNode.add(role);
    }
    ((ObjectNode) userRoleNode).set(username, rolesNode);
    if (!params.updateIncludeFileOnly()) {
      echoIfVerbose("Uploading following security.json: " + securityJson1.toPrettyString());
      try (SolrZkClient zkClient = zkClient(zkHost)) {
        installBasicSecurityConfig(zkClient, mapper.writeValueAsBytes(securityJson1));
      } catch (IllegalStateException e) {
        CLIO.out(e.getMessage());
        runtime.exit(1);
      }
    }

    Path includeFile = Path.of(params.solrIncludeFile());
    if (Files.notExists(includeFile) || !Files.isWritable(includeFile)) {
      CLIO.out(
          "Solr include file " + params.solrIncludeFile() + " doesn't exist or is not writeable.");
      printAuthEnablingInstructions(username, password);
      runtime.exit(0);
    }
    Path basicAuthConfFile = Path.of(params.authConfDir(), "basicAuth.conf");

    if (!Files.isWritable(basicAuthConfFile.getParent())) {
      CLIO.out("Cannot write to file: " + basicAuthConfFile.toAbsolutePath());
      printAuthEnablingInstructions(username, password);
      runtime.exit(0);
    }

    Files.writeString(
        basicAuthConfFile,
        "httpBasicAuthUser=" + username + "\nhttpBasicAuthPassword=" + password,
        StandardCharsets.UTF_8);

    // update the solr.in.sh file to contain the necessary authentication lines
    updateIncludeFileEnableAuth(includeFile, basicAuthConfFile);
    final String successMessage =
        String.format(
            Locale.ROOT,
            "Successfully enabled basic auth with username [%s] assigned to all roles (superadmin, admin, index, search).",
            username);
    echo(successMessage);
    if (!params.updateIncludeFileOnly()) {
      Map<String, String> templateUsers = new LinkedHashMap<>();
      templateUsers.put("admin", "admin, index, search");
      templateUsers.put("index", "index, search");
      templateUsers.put("search", "search");
      templateUsers.remove(username);
      CLIO.out(
          "\nIMPORTANT: The following template users have been created with NO password set"
              + " and cannot log in until passwords are assigned:");
      templateUsers.forEach((u, roles) -> CLIO.out("  - " + u + "  (roles: " + roles + ")"));
      CLIO.out("Set their passwords using the Admin UI Security page or the authentication API.");
    }
  }

  private void convertBasicAuth(AuthParams params, boolean rollback) throws Exception {
    if (!rollback && !params.confirmUpgraded()) {
      throw new IllegalArgumentException(
          "Migration requires --confirm-upgraded after all SolrCloud nodes are upgraded"
              + " and older nodes are prevented from joining.");
    }
    if (params.zkHost() == null) {
      printZkHostError(params.zkHostSpecified());
      runtime.exit(1);
      return;
    }
    try (SolrZkClient zkClient = zkClient(params.zkHost())) {
      echo(convertBasicAuth(zkClient, rollback, params.acceptNonBasicRejection()));
    }
  }

  static String convertBasicAuth(SolrZkClient zkClient, boolean rollback)
      throws KeeperException, InterruptedException {
    return convertBasicAuth(zkClient, rollback, false);
  }

  static String convertBasicAuth(
      SolrZkClient zkClient, boolean rollback, boolean acceptNonBasicRejection)
      throws KeeperException, InterruptedException {
    var stat = new Stat();
    byte[] existing;
    try {
      existing = zkClient.getData(SOLR_SECURITY_CONF_PATH, null, stat);
    } catch (KeeperException.NoNodeException e) {
      throw new IllegalArgumentException("No security.json exists in ZooKeeper to convert.", e);
    }
    int nextVersion = stat.getVersion() + 1;
    Map<String, Object> converted =
        rollback
            ? rollbackBasicSecurityConfig(existing, nextVersion)
            : migrateBasicSecurityConfig(existing, nextVersion);
    if (converted == null) {
      if (rollback) {
        return "The security configuration already uses legacy Basic.";
      }
      String status = "The security configuration already uses MultiAuth.";
      try {
        rollbackBasicSecurityConfig(existing, nextVersion);
        return status + " It is eligible for auth rollback.";
      } catch (IllegalArgumentException e) {
        return status + " auth rollback is unavailable. " + e.getMessage();
      }
    }

    if (!rollback && allowsAnonymousRequests(existing) && !acceptNonBasicRejection) {
      throw new IllegalArgumentException(
          "Migration changes blockUnknown=false behavior: non-Basic Authorization headers"
              + " will be rejected with HTTP 401 instead of treated as anonymous. Review clients"
              + " and pass --accept-non-basic-rejection to proceed.");
    }

    var operations = new ArrayList<CuratorOpBuilder>();
    Set<String> checkedNodes =
        rollback ? Set.of() : addMultiAuthReadinessChecks(zkClient, operations);
    byte[] bytes = Utils.toJSON(converted);
    operations.add(
        op -> op.setData().withVersion(stat.getVersion()).forPath(SOLR_SECURITY_CONF_PATH, bytes));
    try {
      zkClient.multi(operations);
    } catch (KeeperException.BadVersionException | KeeperException.NoNodeException e) {
      throw new IllegalStateException(
          "The security configuration or checked node registrations changed. Retry the conversion.",
          e);
    }
    if (rollback) {
      return "Converted the current security configuration to legacy Basic.";
    }
    String migrated = "Migrated security.json to MultiAuth format version 2.";
    if (allowsAnonymousRequests(existing)) {
      migrated +=
          " WARNING: blockUnknown is false. Requests with a non-Basic Authorization header were"
              + " treated as anonymous and are now rejected with 401.";
    }
    var unconfirmed = nodesWithoutMultiAuthSupport(zkClient, checkedNodes);
    if (!unconfirmed.isEmpty()) {
      migrated +=
          " WARNING: these nodes joined during the cutover without advertising support for"
              + " single-scheme MultiAuth and cannot load the migrated policy: "
              + unconfirmed
              + ". Stop them, or run 'bin/solr auth rollback'.";
    }
    return migrated;
  }

  /** Whether the legacy Basic configuration lets unauthenticated requests through. */
  private static boolean allowsAnonymousRequests(byte[] legacy) {
    Object blockUnknown =
        SecuritySections.parse(legacy, "Migration")
            .authn()
            .get(BasicAuthPlugin.PROPERTY_BLOCK_UNKNOWN);
    return blockUnknown != null && !Boolean.parseBoolean(blockUnknown.toString());
  }

  /** Live nodes not in {@code checked} whose registration lacks MultiAuth support. */
  static Set<String> nodesWithoutMultiAuthSupport(SolrZkClient zkClient, Set<String> checked)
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
   * null} for a configuration that already uses MultiAuth.
   */
  @SuppressWarnings("unchecked")
  static Map<String, Object> migrateBasicSecurityConfig(byte[] existing, int nextVersion) {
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
  static Map<String, Object> rollbackBasicSecurityConfig(byte[] existing, int nextVersion) {
    var sections = SecuritySections.parse(existing, "Rollback");
    if (sections.isLegacyBasic()) {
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

  private void disableBasicAuth(AuthParams params) throws Exception {
    clearSecurityJson(params);

    Path includeFile = Path.of(params.solrIncludeFile());
    if (Files.notExists(includeFile) || !Files.isWritable(includeFile)) {
      CLIO.out(
          "Solr include file " + params.solrIncludeFile() + " doesn't exist or is not writeable.");
      CLIO.out(
          "Security has been disabled. Please remove any SOLR_AUTH_TYPE or SOLR_AUTHENTICATION_OPTS configuration from solr.in.sh/solr.in.cmd.\n");
      runtime.exit(0);
    }

    // update the solr.in.sh file to comment out the necessary authentication lines
    updateIncludeFileDisableAuth(includeFile);
  }

  private void printZkHostError(boolean zkHostSpecified) {
    if (zkHostSpecified) {
      CLIO.out(
          "Couldn't get ZooKeeper host. Please make sure that ZooKeeper is running and the correct zk-host has been passed in.");
    } else {
      CLIO.out(
          "Couldn't get ZooKeeper host. Please make sure Solr is running in cloud mode, or a zk-host has been passed in.");
    }
  }

  private static SolrZkClient zkClient(String zkHost) {
    return new SolrZkClient.Builder()
        .withUrl(zkHost)
        .withTimeout(SolrZkClientTimeout.DEFAULT_ZK_CLIENT_TIMEOUT, TimeUnit.MILLISECONDS)
        .build();
  }

  /** Writes the MultiAuth format version 2 policy once every live node supports it. */
  static void installBasicSecurityConfig(SolrZkClient zkClient, byte[] policy)
      throws KeeperException, InterruptedException {
    Stat original = requireEmptySecurityConfig(zkClient);
    requireMultiAuthSupport(zkClient);
    try {
      if (original == null) {
        zkClient.create(SOLR_SECURITY_CONF_PATH, policy, CreateMode.PERSISTENT);
      } else {
        zkClient.setData(SOLR_SECURITY_CONF_PATH, policy, original.getVersion());
      }
    } catch (KeeperException.NodeExistsException | KeeperException.BadVersionException e) {
      // Another writer configured security between the check and this write.
      requireEmptySecurityConfig(zkClient);
      throw new IllegalStateException("security.json changed concurrently. Retry.", e);
    }
  }

  /** Refuses to enable authentication while a rolling upgrade is still in progress. */
  private static void requireMultiAuthSupport(SolrZkClient zkClient)
      throws KeeperException, InterruptedException {
    var unsupported = nodesWithoutMultiAuthSupport(zkClient, Set.of());
    if (!unsupported.isEmpty()) {
      throw new IllegalStateException(
          "Solr nodes "
              + unsupported
              + " do not support MultiAuth format version 2."
              + " Finish upgrading the cluster before enabling authentication.");
    }
  }

  static Stat requireEmptySecurityConfig(SolrZkClient zkClient)
      throws KeeperException, InterruptedException {
    var stat = new Stat();
    try {
      String existing =
          new String(zkClient.getData(SOLR_SECURITY_CONF_PATH, null, stat), StandardCharsets.UTF_8);
      if (!"{}".equals(existing.trim())) {
        throw new IllegalStateException(
            "Security is already enabled. You can disable it with 'bin/solr auth disable'."
                + " Existing security.json: \n"
                + existing);
      }
      return stat;
    } catch (KeeperException.NoNodeException e) {
      return null;
    }
  }

  // ZooKeeper check operations validate the sampled registrations. They cannot fence new nodes;
  // nodesWithoutMultiAuthSupport reports any that register before the write completes.
  /** Adds checks on each live node's registration and returns the checked node names. */
  static Set<String> addMultiAuthReadinessChecks(
      SolrZkClient zkClient, List<CuratorOpBuilder> operations)
      throws KeeperException, InterruptedException {
    var membership = new Stat();
    try {
      var liveNodes =
          new TreeSet<String>(zkClient.getChildren(LIVE_NODES_ZKNODE, null, membership));
      if (liveNodes.isEmpty()) {
        throw new IllegalStateException(
            "No live Solr nodes can confirm support for single-scheme MultiAuth.");
      }

      try (var reader = new ZkStateReader(zkClient)) {
        var offline = new TreeSet<String>();
        List<String> collections;
        try {
          collections = zkClient.getChildren(COLLECTIONS_ZKNODE, null);
        } catch (KeeperException.NoNodeException e) {
          collections = List.of();
        }
        for (String collection : collections) {
          var state = reader.getCollectionLive(collection);
          if (state == null) {
            throw new IllegalStateException(
                "Collection state is unavailable for "
                    + collection
                    + ". Wait for any collection create or delete to finish and retry."
                    + " If this persists, check the named collection in ZooKeeper"
                    + " and reconcile any abandoned entry before retrying.");
          }
          state
              .replicaStream()
              .map(Replica::getNodeName)
              .filter(node -> !liveNodes.contains(node))
              .forEach(offline::add);
        }
        if (!offline.isEmpty()) {
          throw new IllegalStateException("Bring replica hosts online before cutover: " + offline);
        }
      }

      for (String node : liveNodes) {
        String path = LIVE_NODES_ZKNODE + "/" + node;
        var registrationStat = new Stat();
        if (!advertisesMultiAuth(zkClient.getData(path, null, registrationStat))) {
          throw new IllegalStateException(
              "Solr node " + node + " does not advertise support for single-scheme MultiAuth.");
        }
        operations.add(op -> op.check().withVersion(registrationStat.getVersion()).forPath(path));
      }

      // Same czxid and cversion means the child list is unchanged.
      Stat checked = zkClient.exists(LIVE_NODES_ZKNODE, null);
      if (checked == null
          || membership.getCzxid() != checked.getCzxid()
          || membership.getCversion() != checked.getCversion()) {
        throw new IllegalStateException(
            "SolrCloud membership changed while checking cutover readiness. Retry.");
      }
      return liveNodes;
    } catch (KeeperException.NoNodeException e) {
      throw new IllegalStateException(
          "SolrCloud membership is unavailable or changed during the readiness check.", e);
    }
  }

  private void clearSecurityJson(AuthParams params) throws Exception {
    if (!params.updateIncludeFileOnly()) {
      String zkHost = params.zkHost();
      if (zkHost == null) {
        runtime.print("ZK Host not found. Solr should be running in cloud mode.");
        runtime.exit(1);
      }

      echoIfVerbose("Uploading following security.json: {}");

      try (SolrZkClient zkClient = zkClient(zkHost)) {
        zkClient.makePath("/security.json", "{}".getBytes(StandardCharsets.UTF_8), false);
      }
    }
  }

  private void printAuthEnablingInstructions(String username, String password) {
    if (Constants.WINDOWS) {
      CLIO.out(
          "\nAdd the following lines to the solr.in.cmd file so that the solr.cmd script can use subsequently.\n");
      CLIO.out(
          "set SOLR_AUTH_TYPE=basic\n"
              + "set SOLR_AUTHENTICATION_OPTS=\"-Dsolr.security.auth.basicauth.credentials="
              + username
              + ":"
              + password
              + "\"\n");
    } else {
      CLIO.out(
          "\nAdd the following lines to the solr.in.sh file so that the ./solr script can use"
              + " subsequently.\n");
      CLIO.out(
          "SOLR_AUTH_TYPE=\"basic\"\n"
              + "SOLR_AUTHENTICATION_OPTS=\"-Dsolr.security.auth.basicauth.credentials="
              + username
              + ":"
              + password
              + "\"\n");
    }
  }

  /**
   * This will update the include file (e.g. solr.in.sh / solr.in.cmd) with the authentication
   * parameters.
   *
   * @param includeFile The include file
   * @param basicAuthConfFile If basicAuth, the path of the file containing credentials. If not,
   *     null.
   */
  private void updateIncludeFileEnableAuth(Path includeFile, Path basicAuthConfFile)
      throws IOException {
    List<String> includeFileLines = Files.readAllLines(includeFile, StandardCharsets.UTF_8);
    for (int i = 0; i < includeFileLines.size(); i++) {
      String line = includeFileLines.get(i);
      if (authenticationVariables.contains(line.trim().split("=")[0].trim())) { // Non-Windows
        includeFileLines.set(i, "# " + line);
      }
      if (line.trim().split("=")[0].trim().startsWith("set ")
          && authenticationVariables.contains(
              line.trim().split("=")[0].trim().substring(4))) { // Windows
        includeFileLines.set(i, "REM " + line);
      }
    }
    includeFileLines.add(""); // blank line

    if (basicAuthConfFile != null) { // for basicAuth
      if (Constants.WINDOWS) {
        includeFileLines.add("REM The following lines added by solr.cmd for enabling BasicAuth");
        includeFileLines.add("set SOLR_AUTH_TYPE=basic");
        includeFileLines.add(
            "set SOLR_AUTHENTICATION_OPTS=\"-Dsolr.httpclient.config=" + basicAuthConfFile + "\"");
      } else {
        includeFileLines.add("# The following lines added by ./solr for enabling BasicAuth");
        includeFileLines.add("SOLR_AUTH_TYPE=\"basic\"");
        includeFileLines.add(
            "SOLR_AUTHENTICATION_OPTS=\"-Dsolr.httpclient.config=" + basicAuthConfFile + "\"");
      }
    }

    String lines = includeFileLines.stream().collect(Collectors.joining(System.lineSeparator()));
    Files.writeString(includeFile, lines, StandardCharsets.UTF_8);

    if (basicAuthConfFile != null) {
      echoIfVerbose("Written out credentials file: " + basicAuthConfFile);
    }
    echoIfVerbose("Updated Solr include file: " + includeFile.toAbsolutePath());
  }

  private void updateIncludeFileDisableAuth(Path includeFile) throws IOException {
    List<String> includeFileLines = Files.readAllLines(includeFile, StandardCharsets.UTF_8);
    boolean hasChanged = false;
    for (int i = 0; i < includeFileLines.size(); i++) {
      String line = includeFileLines.get(i);
      if (authenticationVariables.contains(line.trim().split("=")[0].trim())) { // Non-Windows
        includeFileLines.set(i, "# " + line);
        hasChanged = true;
      }
      if (line.trim().split("=")[0].trim().startsWith("set ")
          && authenticationVariables.contains(
              line.trim().split("=")[0].trim().substring(4))) { // Windows
        includeFileLines.set(i, "REM " + line);
        hasChanged = true;
      }
    }
    if (hasChanged) {
      String lines = includeFileLines.stream().collect(Collectors.joining(System.lineSeparator()));
      Files.writeString(includeFile, lines, StandardCharsets.UTF_8);
      echoIfVerbose("Commented out necessary lines from " + includeFile.toAbsolutePath());
    }
  }

  @Override
  public void runImpl(CommandLine cli) throws Exception {
    ensureArgumentIsValidBooleanIfPresent(
        BLOCK_UNKNOWN_OPTION.getLongOpt(), cli.getOptionValue(BLOCK_UNKNOWN_OPTION));
    ensureArgumentIsValidBooleanIfPresent(
        UPDATE_INCLUDE_FILE_OPTION.getLongOpt(), cli.getOptionValue(UPDATE_INCLUDE_FILE_OPTION));

    String type = cli.getOptionValue(TYPE_OPTION, "basicAuth");
    // switch structure is here to support future auth options like oAuth
    if (type.equals("basicAuth")) {
      boolean updateIncludeFileOnly =
          Boolean.parseBoolean(cli.getOptionValue(UPDATE_INCLUDE_FILE_OPTION, "false"));
      String zkHost = null;
      if (!updateIncludeFileOnly) {
        try {
          zkHost = CLIUtils.getZkHost(cli);
        } catch (Exception e) {
          echoIfVerbose("Could not resolve ZooKeeper host: " + e.getMessage());
        }
      }
      AuthParams params =
          new AuthParams(
              Boolean.parseBoolean(cli.getOptionValue(PROMPT_OPTION, "false")),
              cli.getOptionValue(CommonCLIOptions.CREDENTIALS_OPTION),
              cli.getOptionValue(BLOCK_UNKNOWN_OPTION),
              updateIncludeFileOnly,
              cli.getOptionValue(SOLR_INCLUDE_FILE_OPTION),
              cli.getOptionValue(AUTH_CONF_DIR_OPTION),
              cli.hasOption(CommonCLIOptions.ZK_HOST_OPTION),
              zkHost,
              cli.hasOption(CONFIRM_UPGRADED_OPTION),
              cli.hasOption(ACCEPT_NON_BASIC_REJECTION_OPTION));
      handleCommand(cli.getArgs()[0], params);
    } else {
      throw new IllegalStateException("Only type=basicAuth supported at the moment.");
    }
  }

  @Override
  public int callTool() throws Exception {
    ensureArgumentIsValidBooleanIfPresent(BLOCK_UNKNOWN_OPTION.getLongOpt(), blockUnknown);
    ensureArgumentIsValidBooleanIfPresent(
        UPDATE_INCLUDE_FILE_OPTION.getLongOpt(), updateIncludeFileOnly);

    // switch structure is here to support future auth options like oAuth
    if (!"basicAuth".equals(type)) {
      throw new IllegalStateException("Only type=basicAuth supported at the moment.");
    }

    boolean updateIncludeFileOnlyBool = Boolean.parseBoolean(updateIncludeFileOnly);
    String zkHost = null;
    if (!updateIncludeFileOnlyBool) {
      try {
        zkHost = zkOpts.resolveZkHost();
      } catch (Exception e) {
        echoIfVerbose("Could not resolve ZooKeeper host: " + e.getMessage());
      }
    }
    AuthParams params =
        new AuthParams(
            Boolean.parseBoolean(promptOption),
            zkOpts.credentials,
            blockUnknown,
            updateIncludeFileOnlyBool,
            solrIncludeFile,
            authConfDir,
            zkOpts.zkHost != null || zkOpts.solrConnection != null,
            zkHost,
            confirmUpgraded,
            acceptNonBasicRejection);
    handleCommand(authCommand, params);
    return 0;
  }
}
