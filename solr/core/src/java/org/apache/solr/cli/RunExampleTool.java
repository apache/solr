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

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.GeneralSecurityException;
import java.security.SecureRandom;
import java.security.cert.X509Certificate;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Scanner;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;
import org.apache.commons.cli.CommandLine;
import org.apache.commons.cli.Option;
import org.apache.commons.cli.Options;
import org.apache.commons.exec.DefaultExecuteResultHandler;
import org.apache.commons.exec.DefaultExecutor;
import org.apache.commons.exec.ExecuteException;
import org.apache.commons.exec.Executor;
import org.apache.commons.exec.environment.EnvironmentUtils;
import org.apache.commons.io.file.PathUtils;
import org.apache.solr.client.solrj.SolrClient;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.util.EnvUtils;
import org.apache.solr.common.util.TimeSource;
import org.apache.solr.core.ZkContainer;
import org.apache.solr.util.TimeOut;
import org.noggit.CharArr;
import org.noggit.JSONWriter;

/**
 * Supports start command in the bin/solr script.
 *
 * <p>Enhances start command by providing an interactive session with the user to launch (or
 * relaunch the -e cloud example)
 */
@SuppressWarnings("UnnecessarilyFullyQualified")
@picocli.CommandLine.Command(
    name = "run_example",
    hidden = true,
    description =
        "Enhances the start command by providing an interactive session with the user to launch"
            + " (or relaunch) one of the bundled examples.",
    footerHeading = "%nExamples:%n",
    footer = {
      "  # Launch the interactive SolrCloud example",
      "  bin/solr start -e cloud",
      "",
      "  # Launch the techproducts example, accepting all prompt defaults",
      "  bin/solr start -e techproducts --no-prompt"
    })
public class RunExampleTool extends ToolBase {

  private static final String PROMPT_FOR_NUMBER = "Please enter %s [%d]: ";
  private static final String PROMPT_FOR_NUMBER_IN_RANGE =
      "Please enter %s between %d and %d [%d]: ";
  private static final String PROMPT_NUMBER_TOO_SMALL =
      "%d is too small! " + PROMPT_FOR_NUMBER_IN_RANGE;
  private static final String PROMPT_NUMBER_TOO_LARGE =
      "%d is too large! " + PROMPT_FOR_NUMBER_IN_RANGE;

  /** Recommended/default number of nodes forming the cloud example's embedded ZK ensemble. */
  private static final int ZK_QUORUM_RECOMMENDED_SIZE = 3;

  private static final int ZK_ENSEMBLE_MIN_SIZE = 1;
  private static final int ZK_ENSEMBLE_MAX_SIZE = 7;
  private static final int ZK_ADDITIONAL_NODES_MAX = 3;

  private static final String ZK_QUORUM_ROLE_ARG =
      "-Dsolr.node.roles=data:on,overseer:allowed,zookeeper_quorum:on";

  /** How long to wait for all cloud example nodes to become live before giving up. */
  private static final long WAIT_FOR_LIVE_NODES_TIMEOUT_MS = 60_000L;

  /**
   * @deprecated Only used by the commons-cli parser; the picocli path declares this as an annotated
   *     field.
   */
  @Deprecated
  private static final Option NO_PROMPT_OPTION =
      Option.builder("y")
          .longOpt("no-prompt")
          .desc(
              "Don't prompt for input; accept all defaults when running examples that accept user input.")
          .get();

  /**
   * @deprecated Only used by the commons-cli parser; the picocli path declares this as an annotated
   *     field.
   */
  @Deprecated
  private static final Option SCRIPT_INPUTS_OPTION =
      Option.builder()
          .longOpt("script-inputs")
          .hasArg()
          .argName("VALUES")
          .desc(
              "Provide comma-separated values for the interactive session's prompts. Same as --no-prompt but uses provided values instead of defaults. "
                  + "Example: --script-inputs 3,8983,8984,8985,\"gettingstarted\",2,2,_default")
          .build();

  /**
   * @deprecated Only used by the commons-cli parser; the picocli path declares this as an annotated
   *     field.
   */
  @Deprecated
  private static final Option EXAMPLE_OPTION =
      Option.builder("e")
          .longOpt("example")
          .hasArg()
          .argName("NAME")
          .required()
          .desc(
              "Name of the example to launch, one of: cloud, secure, techproducts, schemaless, films.")
          .get();

  /**
   * @deprecated Only used by the commons-cli parser; the picocli path declares this as an annotated
   *     field.
   */
  @Deprecated
  private static final Option SCRIPT_OPTION =
      Option.builder()
          .longOpt("script")
          .hasArg()
          .argName("PATH")
          .desc("Path to the bin/solr script.")
          .get();

  /**
   * @deprecated Only used by the commons-cli parser; the picocli path declares this as an annotated
   *     field.
   */
  @Deprecated
  private static final Option SERVER_DIR_OPTION =
      Option.builder("d")
          .longOpt("server-dir")
          .hasArg()
          .argName("DIR")
          .required()
          .desc("Path to the Solr server directory.")
          .get();

  /**
   * @deprecated Only used by the commons-cli parser; the picocli path declares this as an annotated
   *     field.
   */
  @Deprecated
  private static final Option FORCE_OPTION =
      Option.builder("f")
          .longOpt("force")
          .argName("FORCE")
          .desc("Force option in case Solr is run as root.")
          .get();

  /**
   * @deprecated Only used by the commons-cli parser; the picocli path declares this as an annotated
   *     field.
   */
  @Deprecated
  private static final Option EXAMPLE_DIR_OPTION =
      Option.builder()
          .longOpt("example-dir")
          .hasArg()
          .argName("DIR")
          .desc(
              "Path to the Solr example directory; if not provided, ${serverDir}/../example is expected to exist.")
          .get();

  /**
   * @deprecated Only used by the commons-cli parser; the picocli path declares this as an annotated
   *     field.
   */
  @Deprecated
  private static final Option SOLR_HOME_OPTION =
      Option.builder()
          .longOpt("solr-home")
          .hasArg()
          .argName("SOLR_HOME_DIR")
          .required(false)
          .desc(
              "Path to the Solr home directory; if not provided, ${serverDir}/solr is expected to exist.")
          .get();

  /**
   * @deprecated Only used by the commons-cli parser; the picocli path declares this as an annotated
   *     field.
   */
  @Deprecated
  private static final Option URL_SCHEME_OPTION =
      Option.builder()
          .longOpt("url-scheme")
          .hasArg()
          .argName("SCHEME")
          .desc("Solr URL scheme: http or https, defaults to http if not specified.")
          .get();

  /**
   * @deprecated Only used by the commons-cli parser; the picocli path declares this as an annotated
   *     field.
   */
  @Deprecated
  private static final Option PORT_OPTION =
      Option.builder("p")
          .longOpt("port")
          .hasArg()
          .argName("PORT")
          .desc("Specify the port to start the Solr HTTP listener on; default is 8983.")
          .get();

  /**
   * @deprecated Only used by the commons-cli parser; the picocli path declares this as an annotated
   *     field.
   */
  @Deprecated
  private static final Option HOST_OPTION =
      Option.builder()
          .longOpt("host")
          .hasArg()
          .argName("HOSTNAME")
          .desc("Specify the hostname for this Solr instance.")
          .get();

  /**
   * @deprecated Only used by the commons-cli parser; the picocli path declares this as an annotated
   *     field.
   */
  @Deprecated
  private static final Option USER_MANAGED_OPTION =
      Option.builder().longOpt("user-managed").desc("Start Solr in User Managed mode.").get();

  /**
   * @deprecated Only used by the commons-cli parser; the picocli path declares this as an annotated
   *     field.
   */
  @Deprecated
  private static final Option MEMORY_OPTION =
      Option.builder("m")
          .longOpt("memory")
          .hasArg()
          .argName("MEM")
          .desc(
              "Sets the min (-Xms) and max (-Xmx) heap size for the JVM, such as: -m 4g results in: -Xms4g -Xmx4g; by default, this script sets the heap size to 512m.")
          .get();

  /**
   * @deprecated Only used by the commons-cli parser; the picocli path declares this as an annotated
   *     field.
   */
  @Deprecated
  private static final Option JVM_OPTS_OPTION =
      Option.builder()
          .longOpt("jvm-opts")
          .hasArg()
          .argName("OPTS")
          .desc("Additional options to be passed to the JVM when starting example Solr server(s).")
          .get();

  protected InputStream userInput;
  protected Executor executor;
  protected String script;
  protected Path serverDir;
  protected Path exampleDir;
  protected Path solrHomeDir;
  protected String urlScheme;
  private boolean usingScriptInputs = false;

  /**
   * Parameters consumed when starting a single Solr node via the bin/solr script, common to all
   * example modes.
   *
   * @param extraArgs extra arguments to pass on to the {@code bin/solr start} command
   */
  record StartSolrParams(
      String example,
      String host,
      String memory,
      String jvmOpts,
      boolean force,
      String credentials,
      List<String> extraArgs) {}

  /**
   * Parameters for running a single-node example (techproducts, schemaless or films), independent
   * of the command line parser.
   *
   * @param zkHost ZooKeeper connection string resolved from option or sysprop, or null
   */
  record RunExampleParams(boolean isCloudMode, String zkHost, int port, StartSolrParams start) {}

  /**
   * Parameters for running the multi-node cloud example, independent of the command line parser.
   *
   * @param scriptInputs comma-separated answers to the example's prompts, or null to run the
   *     interactive session instead
   * @param zkHost ZooKeeper connection string resolved from option or sysprop, or null; for the
   *     cloud example, null means "form our own embedded ZK quorum" rather than connect to one
   * @param basePort first node port; remaining nodes use basePort+1..+3 unless prompted otherwise
   */
  record CloudExampleParams(
      boolean noPrompt, String scriptInputs, String zkHost, int basePort, StartSolrParams start) {}

  // --- picocli fields ---

  @picocli.CommandLine.Option(
      names = {"-y", "--no-prompt"},
      description =
          "Don't prompt for input; accept all defaults when running examples that accept user"
              + " input.")
  private boolean noPromptOpt;

  @picocli.CommandLine.Option(
      names = "--script-inputs",
      paramLabel = "VALUES",
      description =
          "Provide comma-separated values for prompts. Same as --no-prompt but uses provided"
              + " values instead of defaults. Example: --script-inputs"
              + " 3,8983,8984,8985,\"gettingstarted\",2,2,_default")
  private String scriptInputsOpt;

  @picocli.CommandLine.Option(
      names = {"-e", "--example"},
      required = true,
      paramLabel = "NAME",
      description =
          "Name of the example to launch, one of: cloud, secure, techproducts, schemaless, films.")
  private String exampleOpt;

  @picocli.CommandLine.Option(
      names = "--script",
      paramLabel = "PATH",
      description = "Path to the bin/solr script.")
  private String scriptOpt;

  @picocli.CommandLine.Option(
      names = {"-d", "--server-dir"},
      required = true,
      paramLabel = "DIR",
      description = "Path to the Solr server directory.")
  private String serverDirOpt;

  @picocli.CommandLine.Option(
      names = {"-f", "--force"},
      description = "Force option in case Solr is run as root.")
  private boolean forceOpt;

  @picocli.CommandLine.Option(
      names = "--example-dir",
      paramLabel = "DIR",
      description =
          "Path to the Solr example directory; if not provided, ${serverDir}/../example is"
              + " expected to exist.")
  private String exampleDirOpt;

  @picocli.CommandLine.Option(
      names = "--solr-home",
      paramLabel = "SOLR_HOME_DIR",
      description =
          "Path to the Solr home directory; if not provided, ${serverDir}/solr is expected to"
              + " exist.")
  private String solrHomeOpt;

  @picocli.CommandLine.Option(
      names = "--url-scheme",
      defaultValue = "http",
      paramLabel = "SCHEME",
      description = "Solr URL scheme: http or https, defaults to http if not specified.")
  private String urlSchemeOpt;

  // No explicit paramLabel: the default "<port>" is what CliDefaultValueProvider keys on, giving
  // the solr.port.listen property / SOLR_PORT_LISTEN, else 8983, as under commons-cli.
  @picocli.CommandLine.Option(
      names = {"-p", "--port"},
      description = "Specify the port to start the Solr HTTP listener on; default is 8983.")
  private int port;

  @picocli.CommandLine.Option(
      names = "--host",
      paramLabel = "HOSTNAME",
      description = "Specify the hostname for this Solr instance.")
  private String hostOpt;

  @picocli.CommandLine.Option(
      names = "--user-managed",
      description = "Start Solr in User Managed mode.")
  private boolean userManagedOpt;

  @picocli.CommandLine.Option(
      names = {"-m", "--memory"},
      paramLabel = "MEM",
      description =
          "Sets the min (-Xms) and max (-Xmx) heap size for the JVM, such as: -m 4g results in:"
              + " -Xms4g -Xmx4g; by default, this script sets the heap size to 512m.")
  private String memoryOpt;

  @picocli.CommandLine.Option(
      names = "--jvm-opts",
      paramLabel = "OPTS",
      description =
          "Additional options to be passed to the JVM when starting example Solr server(s).")
  private String jvmOptsOpt;

  // Likewise "<zkHost>": the zkHost property / ZK_HOST, else null.
  @picocli.CommandLine.Option(
      names = {"-z", "--zk-host"},
      description = "Zookeeper connection string.")
  private String zkHost;

  @picocli.CommandLine.Parameters(
      arity = "0..*",
      paramLabel = "ARG",
      description = "Extra arguments passed through to the underlying bin/solr start command.")
  private String[] extraArgsOpt = new String[0];

  /**
   * Options picocli does not know. {@code bin/solr start -e <example> -Dfoo=bar} forwards the
   * {@code -D} system properties here; they are kept as extra arguments, as {@code
   * SolrCLI.parseCmdLine} does for commons-cli, and anything else is an unknown option.
   */
  @picocli.CommandLine.Unmatched private List<String> unmatchedOpts = new ArrayList<>();

  @picocli.CommandLine.Spec private picocli.CommandLine.Model.CommandSpec spec;

  public RunExampleTool() {
    this(new DefaultToolRuntime());
  }

  /** Default constructor used by the framework when running as a command-line application. */
  public RunExampleTool(ToolRuntime runtime) {
    this(null, System.in, runtime);
  }

  public RunExampleTool(Executor executor, InputStream userInput, ToolRuntime runtime) {
    super(runtime);
    this.executor = (executor != null) ? executor : new DefaultExecutor.Builder<>().get();
    this.userInput = userInput;
  }

  @Override
  public String getName() {
    return "run_example";
  }

  @Override
  public Options getOptions() {
    return super.getOptions()
        .addOption(NO_PROMPT_OPTION)
        .addOption(SCRIPT_INPUTS_OPTION)
        .addOption(EXAMPLE_OPTION)
        .addOption(SCRIPT_OPTION)
        .addOption(SERVER_DIR_OPTION)
        .addOption(SOLR_HOME_OPTION)
        .addOption(FORCE_OPTION)
        .addOption(EXAMPLE_DIR_OPTION)
        .addOption(URL_SCHEME_OPTION)
        .addOption(PORT_OPTION)
        .addOption(HOST_OPTION)
        .addOption(USER_MANAGED_OPTION)
        .addOption(MEMORY_OPTION)
        .addOption(JVM_OPTS_OPTION)
        .addOption(CommonCLIOptions.ZK_HOST_OPTION);
  }

  @Override
  public void runImpl(CommandLine cli) throws Exception {
    if (cli.hasOption(NO_PROMPT_OPTION) && cli.hasOption(SCRIPT_INPUTS_OPTION)) {
      throw new IllegalArgumentException(
          "Cannot use both --no-prompt and --script-inputs options together. "
              + "Use --no-prompt to accept defaults, or --script-inputs to provide specific values.");
    }

    this.urlScheme = cli.getOptionValue(URL_SCHEME_OPTION, "http");
    String exampleType = cli.getOptionValue(EXAMPLE_OPTION);

    initDirs(
        cli.getOptionValue(SERVER_DIR_OPTION),
        cli.getOptionValue(SCRIPT_OPTION),
        cli.getOptionValue(EXAMPLE_DIR_OPTION),
        cli.getOptionValue(SOLR_HOME_OPTION),
        exampleType);

    echoIfVerbose(
        "Running with\nserverDir="
            + serverDir.toAbsolutePath()
            + ",\nexampleDir="
            + exampleDir.toAbsolutePath()
            + ",\nsolrHomeDir="
            + solrHomeDir.toAbsolutePath()
            + "\nscript="
            + script);

    if (!"cloud".equals(exampleType)
        && !"secure".equals(exampleType)
        && !"techproducts".equals(exampleType)
        && !"schemaless".equals(exampleType)
        && !"films".equals(exampleType)) {
      throw new IllegalArgumentException(
          "Unsupported example "
              + exampleType
              + "! Please choose one of: cloud, secure, schemaless, techproducts, or films");
    }

    StartSolrParams startParams =
        new StartSolrParams(
            exampleType,
            cli.getOptionValue(HOST_OPTION),
            cli.getOptionValue(MEMORY_OPTION),
            cli.getOptionValue(JVM_OPTS_OPTION),
            cli.hasOption(FORCE_OPTION),
            cli.getOptionValue(CommonCLIOptions.CREDENTIALS_OPTION),
            readExtraArgs(cli.getArgs()));
    String zkHost =
        CLIUtils.getCliOptionOrPropValue(cli, CommonCLIOptions.ZK_HOST_OPTION, "zkHost", null);
    int port =
        Integer.parseInt(
            cli.getOptionValue(
                PORT_OPTION, System.getenv().getOrDefault("SOLR_PORT_LISTEN", "8983")));
    validatePort(port);

    if ("cloud".equals(exampleType)) {
      runCloudExample(
          new CloudExampleParams(
              cli.hasOption(NO_PROMPT_OPTION),
              cli.getOptionValue(SCRIPT_INPUTS_OPTION),
              zkHost,
              port,
              startParams));
    } else if ("secure".equals(exampleType)) {
      runSecureExample(
          new CloudExampleParams(
              cli.hasOption(NO_PROMPT_OPTION),
              cli.getOptionValue(SCRIPT_INPUTS_OPTION),
              zkHost,
              port,
              startParams),
          cli.hasOption(USER_MANAGED_OPTION));
    } else {
      runExample(
          new RunExampleParams(!cli.hasOption(USER_MANAGED_OPTION), zkHost, port, startParams));
    }
  }

  /**
   * Rejects ports outside the range bin/solr's embedded ZooKeeper (port + 1000) can support, for
   * every example type.
   */
  private static void validatePort(int port) {
    if (port < 1024 || port > 64535) {
      throw new IllegalArgumentException("Choose a port between 1024 and 64535.");
    }
  }

  /** Rejects a quorum node's port whose embedded ZooKeeper ports would exceed 65535. */
  private static void validateQuorumPort(int port) {
    int highest = port + ZkContainer.DEFAULT_ZK_ELECTION_PORT_OFFSET;
    if (highest > 65535) {
      throw new IllegalArgumentException(
          "Port "
              + port
              + " is too high for an embedded ZooKeeper ensemble node, which also needs ports up to "
              + highest
              + ". Choose a lower port.");
    }
  }

  /**
   * Resolves and validates the server, example and Solr home directories plus the bin/solr script
   * from the given raw values, seeding the corresponding tool state.
   */
  void initDirs(
      String serverDirArg,
      String scriptArg,
      String exampleDirArg,
      String solrHomeArg,
      String exampleType)
      throws Exception {
    if ("secure".equals(exampleType) && CLIUtils.isWindows()) {
      throw new IllegalArgumentException(
          "The secure example requires Unix or macOS; Windows is not supported.");
    }
    serverDir = Path.of(serverDirArg);
    if (!Files.isDirectory(serverDir))
      throw new IllegalArgumentException(
          "Value of --server-dir option is invalid! "
              + serverDir.toAbsolutePath()
              + " is not a directory!");

    script = scriptArg;
    if (script != null) {
      if (!Files.isRegularFile(Path.of(script)))
        throw new IllegalArgumentException(
            "Value of --script option is invalid! " + script + " not found");
    } else {
      Path scriptFile =
          serverDir.getParent().resolve("bin").resolve(CLIUtils.isWindows() ? "solr.cmd" : "solr");
      if (Files.isRegularFile(scriptFile)) {
        script = scriptFile.toAbsolutePath().toString();
      } else {
        throw new IllegalArgumentException(
            "Cannot locate the bin/"
                + scriptFile.getFileName().toString()
                + " script! Please pass --script to this application.");
      }
    }

    exampleDir =
        (exampleDirArg != null) ? Path.of(exampleDirArg) : serverDir.getParent().resolve("example");
    boolean exampleDirIsDirectory = Files.isDirectory(exampleDir);
    if (!exampleDirIsDirectory && exampleDirArg != null) {
      throw new IllegalArgumentException(
          "Value of --example-dir option is invalid! "
              + exampleDir.toAbsolutePath()
              + " is not a directory!");
    }
    if (!exampleDirIsDirectory) {
      throw new IllegalArgumentException(
          "The default example directory does not exist or is not a directory. "
              + "This is expected when using the slim Solr distribution, which does not include "
              + "examples. Use the full Solr distribution to run examples, or check that your "
              + "full installation is complete.");
    }

    if (solrHomeArg != null) {
      solrHomeDir = Path.of(solrHomeArg);
    } else {
      String solrHomeProp = EnvUtils.getProperty("solr.home");
      if (solrHomeProp != null && !solrHomeProp.isEmpty()) {
        solrHomeDir = Path.of(solrHomeProp);
      } else if ("cloud".equals(exampleType) || "secure".equals(exampleType)) {
        solrHomeDir = exampleDir.resolve(exampleType);
        if (!Files.isDirectory(solrHomeDir)) Files.createDirectory(solrHomeDir);
      } else {
        solrHomeDir = serverDir.resolve("solr");
      }
    }
    if ("secure".equals(exampleType)) Files.createDirectories(solrHomeDir);
    if (!Files.isDirectory(solrHomeDir))
      throw new IllegalArgumentException(
          "Value of --solr-home option is invalid! "
              + solrHomeDir.toAbsolutePath()
              + " is not a directory!");
  }

  /** Runs the equivalent steps of the Ref Guide security tutorial */
  void runSecureExample(CloudExampleParams params, boolean userManaged) throws Exception {
    StartSolrParams start = params.start();
    if (userManaged || params.zkHost() != null) {
      throw new IllegalArgumentException(
          "The secure example requires its own embedded ZooKeeper in SolrCloud mode.");
    }
    if (start.host() != null
        || start.jvmOpts() != null
        || !start.extraArgs().isEmpty()
        || params.scriptInputs() != null
        || System.getenv("SOLR_DATA_HOME") != null) {
      throw new IllegalArgumentException(
          "Unsupported argument provided.  'secure' example currently only supports: --solr-home,"
              + " -p, --no-prompt, -m, or --force.");
    }
    int port = params.basePort();
    String password = generateSecureExamplePassword();
    Path home = solrHomeDir.toAbsolutePath().normalize();
    echo(
        "Commands below use paths relative to "
            + serverDir.getParent().toAbsolutePath().normalize());
    Path tls = home.resolve("tls");
    Path include = tls.resolve(CLIUtils.isWindows() ? "solr.in.cmd" : "solr.in.sh");
    String zkHost = "localhost:" + (port + 1000);
    Map<String, String> environment = new HashMap<>(EnvironmentUtils.getProcEnvironment());
    environment.put("SOLR_INCLUDE", include.toString());
    environment.put("SOLR_ULIMIT_CHECKS", "false");
    environment.put("SOLR_PID_DIR", home.toString());
    environment.put("SOLR_HOME", tls.toString());
    environment.remove("SOLR_ZK_CREDS_AND_ACLS");
    environment.remove("ZK_HOST");
    echo(
        "Generated password: "
            + password
            + " (used for the keystore and all basic-auth/ZooKeeper demonstration accounts below).");
    echo("ZooKeeper is protected by digest ACLs; its transport remains plaintext on loopback.");
    if (!params.noPrompt()) {
      prompt(
          userInputScanner(),
          "Press Enter to delete and recreate "
              + secureExampleDisplayArgument(home.toString())
              + ", or Ctrl-C to cancel: ",
          "");
    }
    resetSecureExampleHome(home, environment);
    restrictToOwner(home);
    restrictToOwner(Files.createDirectories(tls));
    for (String node : List.of("node1", "node2")) {
      Path nodeHome = Files.createDirectories(home.resolve(node).resolve("solr"));
      for (String file : List.of("solr.xml", "zoo.cfg")) {
        Files.copy(serverDir.resolve("solr").resolve(file), nodeHome.resolve(file));
      }
    }
    writeSecureExampleFile(
        include,
        includeSet("SOLR_ULIMIT_CHECKS", "false")
            + includeSet("SOLR_HOST_BIND", "127.0.0.1")
            + includeSet("SOLR_HOST_ADVERTISE", "127.0.0.1")
            + includeSet("SOLR_PID_DIR", home.toString())
            + includeSet("SOLR_OPTS", "-Dsolr.security.allow.paths=" + home));
    HttpClient https = null;
    boolean ready = false;
    try {
      echo("\n");
      echo("1. Start both nodes.");
      startSecureNodes(params, home, environment, zkHost);
      try (HttpClient http =
          HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build()) {
        waitForSecureNodes(http, "http", port, null, null, "/api/node/health");
      }
      stopSecureNodes(port, environment);

      echo("\n");
      echo("2. Generate a self-signed certificate and PKCS12 key and trust stores.");
      X509Certificate certificate = SecureExampleCertificate.write(tls, password.toCharArray());
      echo("subject=" + certificate.getSubjectX500Principal().getName());
      echo("notBefore=" + certificate.getNotBefore().toInstant());
      echo("notAfter=" + certificate.getNotAfter().toInstant());
      https = secureExampleHttpClient(certificate);
      String trustStore = tls.resolve("solr-ssl.truststore.p12").toString();
      Files.writeString(
          include,
          includeSet("SOLR_SSL_ENABLED", "true")
              + includeSet("SOLR_SSL_KEY_STORE", tls.resolve("solr-ssl.keystore.p12").toString())
              + includeSet("SOLR_SSL_KEY_STORE_TYPE", "PKCS12")
              + includeSet("SOLR_SSL_KEY_STORE_PASSWORD", password)
              + includeSet("SOLR_SSL_TRUST_STORE", trustStore)
              + includeSet("SOLR_SSL_TRUST_STORE_TYPE", "PKCS12")
              + includeSet("SOLR_SSL_TRUST_STORE_PASSWORD", password)
              + includeSetIfUnset("SOLR_SSL_CLIENT_TRUST_STORE", trustStore)
              + includeSet("SOLR_SSL_CLIENT_TRUST_STORE_TYPE", "PKCS12")
              + includeSet("SOLR_SSL_CLIENT_TRUST_STORE_PASSWORD", password)
              + includeSet("SOLR_SSL_NEED_CLIENT_AUTH", "false")
              + includeSet("SOLR_SSL_WANT_CLIENT_AUTH", "false")
              + includeSet("SOLR_SSL_CHECK_PEER_NAME", "true"),
          StandardOpenOption.APPEND);
      for (String file : List.of("solr-ssl.keystore.p12", "solr-ssl.truststore.p12")) {
        restrictToOwner(tls.resolve(file));
      }

      echo("\n");
      echo("3. Restart both nodes with HTTPS and verify the certificate.");
      startSecureNodes(params, home, environment, zkHost);
      waitForSecureNodes(https, "https", port, "admin", password, "/api/node/health");
      echo("\n");
      echo("\n");
      echo(
          "4. Enable Basic Authentication and configure administrator, indexing, and search accounts.");
      runSecureCommand(
          environment,
          script,
          "auth",
          "enable",
          "--type",
          "basicAuth",
          "--credentials",
          "admin:" + password,
          "--block-unknown",
          "true",
          "-z",
          zkHost);
      waitForSecureExample(
          https, "admin", password, secureExampleUrl("https", port, "/api/node/health"));
      secureExampleRequest(
          https,
          "admin",
          password,
          secureExampleUrl("https", port, "/api/cluster/security/authentication"),
          String.format(
              Locale.ROOT,
              """
              {
                "set-user": {
                  "index": "%s",
                  "search": "%s"
                }
              }
              """,
              password,
              password));
      secureExampleRequest(
          https,
          "admin",
          password,
          secureExampleUrl("https", port, "/api/cluster/security/authorization"),
          """
          {
            "update-permission": {"index": 9, "role": ["admin", "search"]},
            "set-user-role": {
              "admin": ["superadmin", "admin"],
              "index": ["index", "search"],
              "search": ["search"]
            }
          }
          """);

      echo("\n");
      echo("\n");
      echo(
          "5. Configure ZooKeeper digest accounts and migrate existing znodes to restricted ACLs.");
      Path credentials = tls.resolve("zk-credentials.properties");
      writeSecureExampleFile(
          credentials,
          String.format(
              Locale.ROOT,
              """
              zkDigestUsername=zk-admin
              zkDigestPassword=%s
              zkDigestReadonlyUsername=zk-readonly
              zkDigestReadonlyPassword=%s
              """,
              password,
              password));
      String zkOptions =
          "-DzkCredentialsInjector=org.apache.solr.common.cloud.VMParamsZkCredentialsInjector "
              + "-DzkCredentialsProvider=org.apache.solr.common.cloud.DigestZkCredentialsProvider "
              + "-DzkACLProvider=org.apache.solr.common.cloud.DigestZkACLProvider ";
      String zkSettings =
          "\n"
              + includeSet(
                  "SOLR_ZK_CREDS_AND_ACLS", zkOptions + "-DzkDigestCredentialsFile=" + credentials)
              + includeAppendToSolrOpts("SOLR_ZK_CREDS_AND_ACLS");
      Files.writeString(include, zkSettings, StandardOpenOption.APPEND);
      echo("Added ZooKeeper settings to " + secureExampleDisplayArgument(include.toString()) + ":");
      echo(zkSettings.strip());
      stopSecureNodes(port, environment);
      startSecureNodes(params, home, environment, zkHost);
      waitForSecureNodes(https, "https", port, "admin", password, "/api/node/health");
      runSecureCommand(environment, script, "zk", "updateacls", "/", "-z", zkHost);
      Map<String, String> adminEnvironment = new HashMap<>(environment);
      adminEnvironment.put("SOLR_INCLUDE", noInclude(home));
      adminEnvironment.put(
          "SOLR_ZK_CREDS_AND_ACLS",
          zkOptions + "-DzkDigestUsername=zk-admin -DzkDigestPassword=" + password);
      runSecureCommand(
          adminEnvironment, script, "zk", "updateacls", "/security.json", "-z", zkHost);

      echo("\n");
      echo("6. Create one shard per node and index the techproducts documents over HTTPS.");
      runSecureCommand(
          environment,
          script,
          "create",
          "-c",
          "techproducts",
          "--shards",
          "2",
          "--replication-factor",
          "1",
          "--conf-dir",
          serverDir
              .resolve("solr/configsets/sample_techproducts_configs/conf")
              .toAbsolutePath()
              .toString(),
          "--solr-url",
          "https://localhost:" + port,
          "--credentials",
          "admin:" + password);
      runSecureCommand(
          environment,
          script,
          "post",
          "-c",
          "techproducts",
          "--credentials",
          "index:" + password,
          "--solr-url",
          "https://localhost:" + port,
          exampleDir.resolve("exampledocs/*.xml").toAbsolutePath().toString());
      waitForSecureNodes(
          https,
          "https",
          port,
          "search",
          password,
          "/api/collections/techproducts/select?q=*:*&rows=0&shards.tolerant=false");
      ready = true;
    } finally {
      if (https != null) https.close();
      if (!ready) {
        echo(
            "Setup failed. See "
                + home
                + "/node{1,2}/logs/solr.log. Run the secure example again to reset it and retry.");
        for (int nodePort : List.of(port + 1, port)) {
          try {
            runSecureCommand(environment, script, "stop", "-p", Integer.toString(nodePort));
          } catch (Exception ignored) {
            // Preserve the setup failure if cleanup also fails.
          }
        }
      }
    }
    echo("\n\n");
    echo(
        "Two-node secure example is ready: https://localhost:"
            + port
            + "/solr/ and https://localhost:"
            + (port + 1)
            + "/solr/");
    echo(
        "HTTP accounts: admin (administration), index (indexing/search), search (search only)."
            + " Password: "
            + password
            + ".");
    echo(
        "ZooKeeper accounts: zk-admin (all), zk-readonly (metadata read only). Password: "
            + password
            + ".");
    echo("Configuration: " + secureExampleDisplayArgument(include.toString()));
    echo("Check status: " + secureExampleScriptHint(include, "status"));
    echo("\n");
    echo("Stop nodes: " + secureExampleScriptHint(include, "stop --all"));
    echo("\n");
    echo(
        "See the Securing Solr tutorial for the individual commands and inter-node trust exercise.");
  }

  private void resetSecureExampleHome(Path home, Map<String, String> environment)
      throws IOException {
    echo("Resetting the secure example in " + secureExampleDisplayArgument(home.toString()));
    Map<String, String> stopEnvironment = new HashMap<>(environment);
    stopEnvironment.put("SOLR_INCLUDE", noInclude(home));
    runSecureCommand(stopEnvironment, script, "stop", "--all");
    PathUtils.deleteDirectory(home);
    Files.createDirectories(home);
  }

  private void startSecureNodes(
      CloudExampleParams params, Path home, Map<String, String> environment, String zkHost)
      throws IOException {
    for (int node = 1; node <= 2; node++) {
      Map<String, String> nodeEnvironment = new HashMap<>(environment);
      nodeEnvironment.put("SOLR_LOGS_DIR", home.resolve("node" + node + "/logs").toString());
      List<String> command =
          new ArrayList<>(
              List.of(
                  script,
                  "start",
                  "--solr-home",
                  home.resolve("node" + node + "/solr").toString(),
                  "--server-dir",
                  serverDir.toAbsolutePath().toString(),
                  "-p",
                  Integer.toString(params.basePort() + node - 1)));
      if (node == 2) command.addAll(List.of("-z", zkHost));
      if (params.start().force()) command.add("--force");
      if (params.start().memory() != null) command.addAll(List.of("-m", params.start().memory()));
      runSecureCommand(nodeEnvironment, command.toArray(String[]::new));
    }
  }

  private void stopSecureNodes(int port, Map<String, String> environment) throws IOException {
    for (int nodePort : List.of(port + 1, port)) {
      runSecureCommand(environment, script, "stop", "-p", Integer.toString(nodePort));
    }
  }

  private static String secureExampleShellQuote(String value) {
    return "'" + value.replace("'", "'\\''") + "'";
  }

  /**
   * Generates a fresh password for the secure example's keystore and demonstration accounts, so
   * every run gets its own secret instead of a hardcoded one.
   */
  private static String generateSecureExamplePassword() {
    final String alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";
    SecureRandom random = new SecureRandom();
    StringBuilder password = new StringBuilder(20);
    for (int i = 0; i < 20; i++) {
      password.append(alphabet.charAt(random.nextInt(alphabet.length())));
    }
    return password.toString();
  }

  private void writeSecureExampleFile(Path file, String content) throws IOException {
    if (!Files.exists(file)) {
      if (supportsPosix(file)) {
        Files.createFile(
            file,
            PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")));
      } else {
        Files.createFile(file);
      }
    }
    Files.writeString(file, content);
  }

  private static boolean supportsPosix(Path path) {
    return path.getFileSystem().supportedFileAttributeViews().contains("posix");
  }

  /** Restricts a file or directory to its owner where the file system has POSIX permissions. */
  private static void restrictToOwner(Path path) throws IOException {
    if (supportsPosix(path)) {
      Files.setPosixFilePermissions(
          path,
          PosixFilePermissions.fromString(Files.isDirectory(path) ? "rwx------" : "rw-------"));
    }
  }

  /** An include-file assignment in {@code solr.in.cmd} or {@code solr.in.sh} syntax. */
  private static String includeSet(String name, String value) {
    return CLIUtils.isWindows()
        ? "set " + name + "=" + value + "\n"
        : name + "=" + secureExampleShellQuote(value) + "\n";
  }

  /** Like {@link #includeSet}, but keeps a value already set in the environment. */
  private static String includeSetIfUnset(String name, String value) {
    return CLIUtils.isWindows()
        ? "if not defined " + name + " set " + name + "=" + value + "\n"
        : name + "=${" + name + ":-" + secureExampleShellQuote(value) + "}\n";
  }

  private static String includeAppendToSolrOpts(String name) {
    return CLIUtils.isWindows()
        ? "set SOLR_OPTS=%SOLR_OPTS% %" + name + "%\n"
        : "SOLR_OPTS=\"$SOLR_OPTS $" + name + "\"\n";
  }

  /**
   * A {@code SOLR_INCLUDE} value that loads no include file: both {@code bin/solr} and {@code
   * solr.cmd} skip a path that does not exist, whereas an empty value falls back to the default
   * include file.
   */
  private static String noInclude(Path home) {
    return home.resolve("no-include").toString();
  }

  private String secureExampleScriptHint(Path include, String arguments) {
    String file = secureExampleDisplayArgument(include.toString());
    return CLIUtils.isWindows()
        ? "set \"SOLR_INCLUDE=" + file + "\" && bin\\solr.cmd " + arguments
        : "SOLR_INCLUDE='" + file + "' ./bin/solr " + arguments;
  }

  /** An HTTP client that trusts only the secure example's generated certificate. */
  private static HttpClient secureExampleHttpClient(X509Certificate certificate)
      throws GeneralSecurityException, IOException {
    TrustManagerFactory trust =
        TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
    trust.init(SecureExampleCertificate.trustStore(certificate));
    SSLContext ssl = SSLContext.getInstance("TLS");
    ssl.init(null, trust.getTrustManagers(), null);
    return HttpClient.newBuilder().sslContext(ssl).connectTimeout(Duration.ofSeconds(10)).build();
  }

  /**
   * A URL on one of the secure example's nodes. Uses {@code 127.0.0.1}, which the nodes bind to,
   * rather than {@code localhost}, which may resolve to {@code ::1} first; {@link HttpClient} does
   * not fall back to the next address.
   */
  private static String secureExampleUrl(String scheme, int port, String path) {
    return scheme + "://127.0.0.1:" + port + path;
  }

  private void secureExampleRequest(
      HttpClient client, String user, String password, String url, String json) throws Exception {
    echo("\nPOST " + url + " (as " + user + ")\n" + json.strip().replace(password, "********"));
    HttpResponse<String> response =
        client.send(
            secureExampleHttpRequest(url, user, password)
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(json))
                .build(),
            HttpResponse.BodyHandlers.ofString());
    if (response.statusCode() / 100 != 2) {
      throw new IOException(
          "Secure example request to "
              + url
              + " failed: HTTP "
              + response.statusCode()
              + "\n"
              + response.body());
    }
  }

  /** Waits for {@code path} to answer with a 2xx on both nodes. */
  private void waitForSecureNodes(
      HttpClient client, String scheme, int port, String user, String password, String path)
      throws Exception {
    for (int nodePort : List.of(port, port + 1)) {
      waitForSecureExample(client, user, password, secureExampleUrl(scheme, nodePort, path));
    }
  }

  private void waitForSecureExample(HttpClient client, String user, String password, String url)
      throws Exception {
    echo("\nGET " + url + (user == null ? "" : " (as " + user + ")"));
    HttpRequest request = secureExampleHttpRequest(url, user, password).GET().build();
    AtomicReference<String> lastFailure = new AtomicReference<>("no response");
    try {
      new TimeOut(60, TimeUnit.SECONDS, TimeSource.NANO_TIME)
          .waitFor(
              "Timed out waiting for " + url,
              () -> {
                try {
                  int status =
                      client.send(request, HttpResponse.BodyHandlers.discarding()).statusCode();
                  lastFailure.set("HTTP " + status);
                  return status / 100 == 2;
                } catch (IOException e) {
                  lastFailure.set(e.toString());
                  return false;
                } catch (InterruptedException e) {
                  Thread.currentThread().interrupt();
                  throw new RuntimeException(e);
                }
              });
    } catch (TimeoutException e) {
      throw new TimeoutException(e.getMessage() + "; last failure: " + lastFailure.get());
    }
  }

  private static HttpRequest.Builder secureExampleHttpRequest(
      String url, String user, String password) {
    HttpRequest.Builder request =
        HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(30));
    if (user != null) {
      String credentials = user + ":" + password;
      request.header(
          "Authorization",
          "Basic "
              + Base64.getEncoder().encodeToString(credentials.getBytes(StandardCharsets.UTF_8)));
    }
    return request;
  }

  private String secureExampleDisplayArgument(String argument) {
    String separator = serverDir.getFileSystem().getSeparator();
    String installPrefix = serverDir.getParent().toAbsolutePath().normalize() + separator;
    return argument.startsWith(installPrefix)
        ? "." + separator + argument.substring(installPrefix.length())
        : argument;
  }

  private void runSecureCommand(Map<String, String> environment, String... arguments)
      throws IOException {
    var command = new org.apache.commons.exec.CommandLine(arguments[0]);
    command.addArguments(Arrays.copyOfRange(arguments, 1, arguments.length), false);
    echo(
        "\n"
            + String.join(
                " ", Arrays.stream(arguments).map(this::secureExampleDisplayArgument).toList()));
    int result = executor.execute(command, environment);
    if (result != 0)
      throw new ExecuteException("Secure example command failed: " + arguments[0], result);
  }

  void runExample(RunExampleParams params) throws Exception {
    String exampleName = params.start().example();
    String collectionName = "schemaless".equals(exampleName) ? "gettingstarted" : exampleName;
    String configSet =
        "techproducts".equals(exampleName) ? "sample_techproducts_configs" : "_default";

    String zkHost = params.zkHost();
    int port = params.port();
    Map<String, Object> nodeStatus =
        startSolr(solrHomeDir, params.isCloudMode(), params.start(), port, zkHost, 30);

    String solrUrl = CLIUtils.normalizeSolrUrl((String) nodeStatus.get("baseUrl"), false);

    // If the example already exists then let the user know they should delete it, or
    // they may get unusual behaviors.
    boolean alreadyExists = false;
    boolean cloudMode = nodeStatus.get("cloud") != null;
    if (cloudMode) {
      if (CLIUtils.safeCheckCollectionExists(
          solrUrl, collectionName, params.start().credentials())) {
        alreadyExists = true;
        echo(
            "\nWARNING: Collection '"
                + collectionName
                + "' already exists, which may make starting this example not work well!");
      }
    } else {
      String coreName = collectionName;
      if (CLIUtils.safeCheckCoreExists(solrUrl, coreName, params.start().credentials())) {
        alreadyExists = true;
        echo(
            "\nWARNING: Core '"
                + coreName
                + "' already exists, which may make starting this example not work well!");
      }
    }

    if (alreadyExists) {
      echo(
          "You may want to run 'bin/solr delete -c "
              + collectionName
              + " --delete-config' first before running the example to ensure a fresh state.");
    }

    if (!alreadyExists) {
      // invoke the CreateTool
      String[] createArgs =
          new String[] {
            "--name", collectionName,
            "--shards", "1",
            "--replication-factor", "1",
            "--conf-name", collectionName,
            "--conf-dir", configSet,
            "--solr-url", solrUrl
          };
      CreateTool createTool = new CreateTool(runtime);
      int createCode = createTool.runTool(SolrCLI.processCommandLineArgs(createTool, createArgs));
      if (createCode != 0)
        throw new Exception(
            "Failed to create " + collectionName + " using command: " + Arrays.asList(createArgs));
    }

    if ("techproducts".equals(exampleName) && !alreadyExists) {

      Path exampledocsDir = this.exampleDir.resolve("exampledocs");
      if (!Files.isDirectory(exampledocsDir)) {
        Path readOnlyExampleDir = serverDir.resolveSibling("example");
        if (Files.isDirectory(readOnlyExampleDir)) {
          exampledocsDir = readOnlyExampleDir.resolve("exampledocs");
        }
      }

      if (Files.isDirectory(exampledocsDir)) {
        echo("Indexing tech product example docs from " + exampledocsDir.toAbsolutePath());

        String[] args =
            new String[] {
              "post",
              "--solr-url",
              solrUrl,
              "--name",
              collectionName,
              "--type",
              "application/xml",
              "--filetypes",
              "xml",
              exampledocsDir.toAbsolutePath().toString()
            };
        PostTool postTool = new PostTool(runtime);
        CommandLine postToolCli = SolrCLI.parseCmdLine(postTool, args);
        postTool.runTool(postToolCli);

      } else {
        echo(
            "exampledocs directory not found, skipping indexing step for the techproducts example");
      }
    } else if ("films".equals(exampleName) && !alreadyExists) {
      try (SolrClient solrClient = CLIUtils.getSolrClient(solrUrl, params.start().credentials())) {
        echo("Adding dense vector field type to films schema");
        SolrCLI.postJsonToSolr(
            solrClient,
            "/" + collectionName + "/schema",
            """
                {
                        "add-field-type" : {
                          "name":"knn_vector_10",
                          "class":"solr.DenseVectorField",
                          "vectorDimension":10,
                          "similarityFunction":"cosine",
                          "knnAlgorithm":"hnsw"
                        }
                      }
                """);

        echo(
            "Adding name, genre, directed_by, initial_release_date, and film_vector fields to films schema");
        SolrCLI.postJsonToSolr(
            solrClient,
            "/" + collectionName + "/schema",
            """
                {
                        "add-field" : {
                          "name":"name",
                          "type":"text_general",
                          "multiValued":false,
                          "stored":true
                        },
                        "add-field" : {
                          "name":"genre",
                          "type":"text_general",
                          "multiValued":true,
                          "stored":true
                        },
                        "add-field" : {
                          "name":"directed_by",
                          "type":"text_general",
                          "multiValued":true,
                          "stored":true
                        },
                        "add-field" : {
                          "name":"initial_release_date",
                          "type":"pdate",
                          "stored":true
                        },
                        "add-field" : {
                          "name":"film_vector",
                          "type":"knn_vector_10",
                          "indexed":true,
                          "stored":true
                        },
                        "add-copy-field" : {
                          "source":"genre",
                          "dest":"_text_"
                        },
                        "add-copy-field" : {
                          "source":"name",
                          "dest":"_text_"
                        },
                        "add-copy-field" : {
                          "source":"directed_by",
                          "dest":"_text_"
                        }
                      }""");

        echo(
            "Adding paramsets \"algo\" and \"algo_b\" to films configuration for relevancy tuning");
        SolrCLI.postJsonToSolr(
            solrClient,
            "/" + collectionName + "/config/params",
            """
                {
                        "set": {
                        "algo_a":{
                               "defType":"dismax",
                               "qf":"name"
                             }
                           },
                           "set": {
                             "algo_b":{
                               "defType":"dismax",
                               "qf":"name",
                               "mm":"100%"
                             }
                            }
                        }
                """);

        Path filmsJsonFile = this.exampleDir.resolve("films").resolve("films.json");
        echo("Indexing films example docs from " + filmsJsonFile.toAbsolutePath());
        String[] args =
            new String[] {
              "post",
              "--solr-url",
              solrUrl,
              "--name",
              collectionName,
              "--type",
              "application/json",
              filmsJsonFile.toAbsolutePath().toString()
            };
        PostTool postTool = new PostTool(runtime);
        CommandLine postToolCli = SolrCLI.parseCmdLine(postTool, args);
        postTool.runTool(postToolCli);

      } catch (Exception ex) {
        throw new SolrException(SolrException.ErrorCode.SERVER_ERROR, ex);
      }

      echo(
          "\nSolr "
              + exampleName
              + " example launched successfully. Direct your Web browser to "
              + solrUrl
              + " to visit the Solr Admin UI");
    }
  }

  void runCloudExample(CloudExampleParams params) throws Exception {

    usingScriptInputs = params.scriptInputs() != null;
    boolean prompt = !params.noPrompt();
    // Default to an embedded ZK quorum; an explicit -z/--zk-host means the caller already has a
    // ZooKeeper to connect to, so there's nothing to form.
    boolean zkQuorum = params.zkHost() == null;
    int quorumSize = ZK_QUORUM_RECOMMENDED_SIZE; // only meaningful when zkQuorum is true
    int numNodes = zkQuorum ? quorumSize : 2;
    int minNodes = 1;
    int maxNodes = 4;
    int defaultPort = params.basePort();
    int[] cloudPorts;

    echo("\nWelcome to the SolrCloud example!\n");

    Scanner readInput = null;
    if (usingScriptInputs) {
      // Create a scanner from the provided script inputs
      String scriptInputsValue = params.scriptInputs();
      InputStream scriptInputsStream =
          new ByteArrayInputStream(scriptInputsValue.getBytes(StandardCharsets.UTF_8));
      readInput = new Scanner(scriptInputsStream, StandardCharsets.UTF_8);
      readInput.useDelimiter(",");
      prompt = true; // Enable prompting code path, but reading from script inputs instead of user
    } else if (prompt) {
      readInput = userInputScanner();
    }

    if (prompt) {
      if (!usingScriptInputs) {
        echo(
            "This interactive session will help you launch a SolrCloud cluster on your local workstation.");
      }

      if (zkQuorum) {
        quorumSize =
            promptForInt(
                readInput,
                String.format(
                    Locale.ROOT,
                    "How many nodes should form the embedded ZooKeeper ensemble?" + " [%d]: ",
                    ZK_QUORUM_RECOMMENDED_SIZE),
                "a number",
                ZK_QUORUM_RECOMMENDED_SIZE,
                ZK_ENSEMBLE_MIN_SIZE,
                ZK_ENSEMBLE_MAX_SIZE);

        int additionalNodes =
            promptForInt(
                readInput,
                "How many additional Solr nodes do you want? (these just connect to the"
                    + " ensemble) [0]: ",
                "a number",
                0,
                0,
                ZK_ADDITIONAL_NODES_MAX);

        numNodes = quorumSize + additionalNodes;

        echo(
            "Ok, let's start up "
                + numNodes
                + " Solr nodes for your example SolrCloud cluster, with the first "
                + quorumSize
                + " forming an embedded ZooKeeper quorum.");
      } else {
        // get the number of nodes to start
        numNodes =
            promptForInt(
                readInput,
                String.format(
                    Locale.ROOT,
                    "To begin, how many Solr nodes would you like to run in your local cluster?"
                        + " (specify %d-%d nodes) [%d]: ",
                    minNodes,
                    maxNodes,
                    numNodes),
                "a number",
                numNodes,
                minNodes,
                maxNodes);

        echo("Ok, let's start up " + numNodes + " Solr nodes for your example SolrCloud cluster.");
      }

      cloudPorts = buildCloudPorts(zkQuorum, defaultPort, numNodes);

      // get the ports for each port
      for (int n = 0; n < numNodes; n++) {
        String promptMsg =
            String.format(
                Locale.ROOT, "Please enter the port for node%d [%d]: ", (n + 1), cloudPorts[n]);
        int port = promptForPort(readInput, n + 1, promptMsg, cloudPorts[n]);
        while (!isPortAvailable(port)) {
          port =
              promptForPort(
                  readInput,
                  n + 1,
                  "Oops! Looks like port "
                      + port
                      + " is already being used by another process. Please choose a different port.",
                  cloudPorts[n]);
        }

        cloudPorts[n] = port;
        echoIfVerbose("Using port " + port + " for node " + (n + 1));
      }
    } else {
      cloudPorts = buildCloudPorts(zkQuorum, defaultPort, numNodes);
      if (zkQuorum) {
        echo(
            "Starting up "
                + numNodes
                + " Solr nodes for your example SolrCloud cluster, with the first "
                + quorumSize
                + " forming an embedded ZooKeeper quorum.\n");
      } else {
        echo("Starting up " + numNodes + " Solr nodes for your example SolrCloud cluster.\n");
      }
    }

    // setup a unique solr.solr.home directory for each node
    Path node1Dir = setupSolrHomeDir(serverDir, solrHomeDir, "node1");
    for (int n = 2; n <= numNodes; n++) {
      Path nodeNDir = solrHomeDir.resolve("node" + n);
      if (!Files.isDirectory(nodeNDir)) {
        echo("Cloning " + node1Dir.toAbsolutePath() + " into\n   " + nodeNDir.toAbsolutePath());
        PathUtils.copyDirectory(node1Dir, nodeNDir, StandardCopyOption.REPLACE_EXISTING);
      } else {
        echo(nodeNDir.toAbsolutePath() + " already exists.");
      }
    }

    // deal with extra args passed to the script to run the example
    String zkHost = params.zkHost();
    Map<String, Object> nodeStatus = null;
    int firstPlainNode; // 0-based index of the first node that just connects, no special role

    if (zkQuorum) {
      for (int n = 0; n < quorumSize; n++) {
        validateQuorumPort(cloudPorts[n]);
      }
      // Bootstrap a single-member ensemble on node 1, then grow it one node at a time: each new
      // member lists the current members plus itself, and joins the running ensemble through
      // ZooKeeper's dynamic reconfiguration before its startup returns.
      echo(
          "\nStarting node 1 as a one-member embedded ZooKeeper ensemble, then adding nodes 2-"
              + quorumSize
              + " to it one at a time ...");
      StartSolrParams quorumStart = withExtraArg(params.start(), ZK_QUORUM_ROLE_ARG);
      // The nodes find their own entry in zkHost by the host they advertise, or by a local
      // address on their ZK port. 127.0.0.1 rather than localhost, which can also resolve to ::1,
      // where the embedded ZooKeeper (bound to loopback IPv4) refuses connections.
      String zkHostName = params.start().host() != null ? params.start().host() : "127.0.0.1";
      StringBuilder ensemble = new StringBuilder();
      for (int n = 0; n < quorumSize; n++) {
        if (n > 0) ensemble.append(",");
        ensemble
            .append(zkHostName)
            .append(":")
            .append(cloudPorts[n] + ZkContainer.DEFAULT_ZK_CLIENT_PORT_OFFSET);
        Path nodeDir =
            (n == 0)
                ? node1Dir.resolve("solr")
                : solrHomeDir.resolve("node" + (n + 1)).resolve("solr");
        Map<String, Object> status =
            startSolr(nodeDir, true, quorumStart, cloudPorts[n], ensemble.toString(), 30);
        if (n == 0) {
          nodeStatus = status;
        }
      }
      zkHost = ensemble.toString();

      firstPlainNode = quorumSize;
    } else {
      // start the first node (most likely with embedded ZK)
      nodeStatus =
          startSolr(node1Dir.resolve("solr"), true, params.start(), cloudPorts[0], zkHost, 30);

      if (zkHost == null) {
        @SuppressWarnings("unchecked")
        Map<String, Object> cloudStatus = (Map<String, Object>) nodeStatus.get("cloud");
        if (cloudStatus != null) {
          String zookeeper = (String) cloudStatus.get("ZooKeeper");
          if (zookeeper != null) zkHost = zookeeper;
        }
        if (zkHost == null)
          throw new Exception("Could not get the ZooKeeper connection string for node1!");
      }

      firstPlainNode = 1;
    }

    // start any remaining nodes as plain members connecting to the now-formed ensemble
    for (int n = firstPlainNode; n < numNodes; n++)
      startSolr(
          solrHomeDir.resolve("node" + (n + 1)).resolve("solr"),
          true,
          params.start(),
          cloudPorts[n],
          zkHost,
          30);

    String solrUrl = CLIUtils.normalizeSolrUrl((String) nodeStatus.get("baseUrl"), false);

    // wait until live nodes == numNodes; same check as `bin/solr assert --cloud-nodes`. A
    // node joining the cluster can be slower than usual (e.g. right after its embedded ZooKeeper
    // joined the ensemble), so a timeout here is just a warning, not fatal -- collection creation
    // below
    // retries on its own if the cluster is still settling in.
    try {
      new AssertTool(runtime)
          .runAssert(
              new AssertTool.AssertParams(
                  null,
                  WAIT_FOR_LIVE_NODES_TIMEOUT_MS,
                  false,
                  params.start().credentials(),
                  List.of(new AssertTool.Assertion.CloudNodes(solrUrl, numNodes))));
    } catch (AssertTool.AssertionFailureException afe) {
      echo(
          "\nWARNING: "
              + afe.getMessage()
              + " Please check the solr.log for each node to look for errors.\n");
    }

    // create the collection
    String collectionName =
        createCloudExampleCollection(
            numNodes, readInput, prompt, solrUrl, params.start().credentials());

    echo("\n\nSolrCloud example running, please visit: " + solrUrl + " \n");
  }

  /** Computes the Solr ports to use for each node of the cloud example. */
  private static int[] buildCloudPorts(boolean zkQuorum, int defaultPort, int count) {
    int[] ports = new int[count];
    if (zkQuorum) {
      // Each quorum node also claims solrPort + 1000/1010/1020 for its embedded ZK's
      // client/quorum/leader ports. Spacing nodes 100 ports apart keeps every node's whole
      // port cluster clear of every other node's, for any reasonable node count.
      for (int n = 0; n < count; n++) {
        ports[n] = defaultPort + (n * 100);
      }
    } else if (defaultPort == 8983) {
      int[] classicPorts = {8983, 7574, 8984, 7575};
      System.arraycopy(classicPorts, 0, ports, 0, count);
    } else {
      // Override the old default port numbers if user has started the example overriding
      // SOLR_PORT_LISTEN
      for (int n = 0; n < count; n++) {
        ports[n] = defaultPort + n;
      }
    }
    return ports;
  }

  /** Returns a copy of {@code params} with {@code extraArg} appended to its extra arguments. */
  private static StartSolrParams withExtraArg(StartSolrParams params, String extraArg) {
    List<String> extraArgs = new ArrayList<>(params.extraArgs());
    extraArgs.add(extraArg);
    return new StartSolrParams(
        params.example(),
        params.host(),
        params.memory(),
        params.jvmOpts(),
        params.force(),
        params.credentials(),
        extraArgs);
  }

  Map<String, Object> startSolr(
      Path solrHomeDir,
      boolean cloudMode,
      StartSolrParams params,
      int port,
      String zkHost,
      int maxWaitSecs)
      throws Exception {

    String host = params.host();
    String memory = params.memory();
    String jvmOpts = params.jvmOpts();

    Path cwd = Path.of(System.getProperty("user.dir"));
    Path binDir = Path.of(script).getParent();

    boolean isWindows = CLIUtils.isWindows();
    String callScript = (!isWindows && cwd.equals(binDir.getParent())) ? "bin/solr" : script;

    String cwdPath = cwd.toAbsolutePath().toString();
    String solrHome = solrHomeDir.toAbsolutePath().toRealPath().toString();

    // don't display a huge path for solr home if it is relative to the cwd
    if (!isWindows && cwdPath.length() > 1 && solrHome.startsWith(cwdPath))
      solrHome = solrHome.substring(cwdPath.length() + 1);

    // Built as discrete arguments (never a single string later re-tokenized by
    // CommandLine.parse()) so that values containing whitespace, such as a --solr-home path,
    // survive intact.
    List<String> command = new ArrayList<>();
    command.add(callScript);
    command.add("start");
    if (!cloudMode) command.add("--user-managed");
    command.add("-p");
    command.add(Integer.toString(port));
    command.add("--solr-home");
    command.add(solrHome);
    command.add("--server-dir");
    command.add(serverDir.toAbsolutePath().toString());
    if (host != null && !"localhost".equals(host)) {
      command.add("--host");
      command.add(host);
    }
    if (zkHost != null) {
      command.add("-z");
      command.add(zkHost);
    }
    if (memory != null) {
      command.add("-m");
      command.add(memory);
    }
    if (params.force()) command.add("--force");
    if (isVerbose()) command.add("--verbose");
    command.addAll(params.extraArgs());
    if ("techproducts".equals(params.example())) {
      command.addAll(
          List.of(
              "-Dsolr.modules=clustering,extraction,langid,ltr,scripting,sql",
              "-Dsolr.ltr.enabled=true",
              "-Dsolr.clustering.enabled=true"));
    }
    if (jvmOpts != null && !jvmOpts.isEmpty()) {
      command.add("--jvm-opts");
      command.add(jvmOpts);
    }

    String cmdStr = String.join(" ", command);
    echo("\nStarting up Solr on port " + port + " using command:");
    echo(cmdStr + "\n");

    String solrUrl =
        String.format(
            Locale.ROOT, "%s://%s:%d/solr", urlScheme, (host != null ? host : "localhost"), port);

    String credentials = null; // for now, we don't need it for example tool.  But we should.

    Map<String, Object> nodeStatus = checkPortConflict(solrUrl, credentials, solrHomeDir, port);
    if (nodeStatus != null)
      return nodeStatus; // the server they are trying to start is already running

    var startCmd = new org.apache.commons.exec.CommandLine(command.get(0));
    startCmd.addArguments(command.subList(1, command.size()).toArray(String[]::new), false);

    String nodeLogsDir =
        cloudMode
            ? nodeLogsDir(solrHomeDir, EnvironmentUtils.getProcEnvironment().get("SOLR_LOGS_DIR"))
            : null;

    if (isWindows) {
      // On Windows, the execution doesn't return, so we have to execute async
      // and when calling the script, it seems to be inheriting the environment that launched this
      // app, so we have to prune out env vars that may cause issues
      Map<String, String> startEnv = new HashMap<>();
      Map<String, String> procEnv = EnvironmentUtils.getProcEnvironment();
      if (procEnv != null) {
        for (Map.Entry<String, String> entry : procEnv.entrySet()) {
          String envVar = entry.getKey();
          String envVarVal = entry.getValue();
          if (envVarVal != null && !"EXAMPLE".equals(envVar) && !envVar.startsWith("SOLR_")) {
            startEnv.put(envVar, envVarVal);
          }
        }
      }
      if (nodeLogsDir != null) {
        startEnv.put("SOLR_LOGS_DIR", nodeLogsDir);
      }
      DefaultExecuteResultHandler handler = new DefaultExecuteResultHandler();
      executor.execute(startCmd, startEnv, handler);
      // wait for execution.
      try {
        handler.waitFor(Duration.ofSeconds(3));
      } catch (InterruptedException ie) {
        Thread.currentThread().interrupt();
        // safe to ignore ...
      }
      if (handler.hasResult() && handler.getExitValue() != 0) {
        throw new Exception(
            "Failed to start Solr using command: "
                + cmdStr
                + " Exception : "
                + handler.getException());
      }
    } else {
      try {
        int code;
        if (nodeLogsDir != null) {
          Map<String, String> startEnv = new HashMap<>(EnvironmentUtils.getProcEnvironment());
          startEnv.put("SOLR_LOGS_DIR", nodeLogsDir);
          code = executor.execute(startCmd, startEnv);
        } else {
          code = executor.execute(startCmd);
        }
        if (code != 0) throw new Exception("Failed to start Solr using command: " + cmdStr);
      } catch (ExecuteException e) {
        throw new Exception("Failed to start Solr using command: " + cmdStr + " Exception : " + e);
      }
    }

    return getNodeStatus(solrUrl, params.credentials(), maxWaitSecs);
  }

  /**
   * The log directory for the cloud node whose Solr home is {@code solrHomeDir}. Nodes share one
   * machine, so one log directory would interleave and rotate away each other's solr.log: each node
   * gets {@code <node>/logs}, as bin/solr does under example/, or a per-node subdirectory of the
   * user's {@code SOLR_LOGS_DIR} when that is set.
   */
  static String nodeLogsDir(Path solrHomeDir, String userLogsDir) {
    final Path nodeDir = solrHomeDir.toAbsolutePath().getParent();
    if (userLogsDir != null && !userLogsDir.isBlank()) {
      return Path.of(userLogsDir).resolve(nodeDir.getFileName().toString()).toString();
    }
    return nodeDir.resolve("logs").toString();
  }

  protected Map<String, Object> checkPortConflict(
      String solrUrl, String credentials, Path solrHomeDir, int port) {
    // quickly check if the port is in use
    if (isPortAvailable(port)) return null; // not in use ... try to start

    Map<String, Object> nodeStatus = null;
    try {
      nodeStatus = (new StatusTool(runtime)).getStatus(solrUrl, credentials);
    } catch (Exception ignore) {
      /* just trying to determine if this example is already running. */
    }

    if (nodeStatus != null) {
      String solr_home = (String) nodeStatus.get("solr_home");
      if (solr_home != null) {
        String solrHomePath = solrHomeDir.toAbsolutePath().toString();
        if (!solrHomePath.endsWith("/")) solrHomePath += "/";
        if (!solr_home.endsWith("/")) solr_home += "/";

        if (solrHomePath.equals(solr_home)) {
          CharArr arr = new CharArr();
          new JSONWriter(arr, 2).write(nodeStatus);
          echo("Solr is already setup and running on port " + port + " with status:\n" + arr);
          echo(
              "\nIf this is not the example node you are trying to start, please choose a different port.");
          nodeStatus.put("baseUrl", solrUrl);
          return nodeStatus;
        }
      }
    }

    throw new IllegalStateException("Port " + port + " is already being used by another process.");
  }

  protected List<String> readExtraArgs(String[] extraArgsArr) {
    List<String> extraArgs = new ArrayList<>();
    if (extraArgsArr != null) {
      for (int e = 0; e < extraArgsArr.length; e++) {
        String arg = extraArgsArr[e];
        if ("e".equals(arg) || "example".equals(arg)) {
          e++; // skip over the example arg
          continue;
        }
        extraArgs.add(arg);
      }
    }
    return extraArgs;
  }

  protected String createCloudExampleCollection(
      int numNodes, Scanner readInput, boolean prompt, String solrUrl, String credentials)
      throws Exception {
    // yay! numNodes SolrCloud nodes running
    int numShards = 2;
    int replicationFactor = 2;
    String cloudConfig = "_default";
    String collectionName = "gettingstarted";

    Path configsetsDir = serverDir.resolve("solr").resolve("configsets");

    if (prompt) {
      echo(
          "\nNow let's create a new collection for indexing documents in your "
              + numNodes
              + "-node cluster.");

      while (true) {
        collectionName =
            prompt(
                readInput,
                "Please provide a name for your new collection: [" + collectionName + "] ",
                collectionName);

        // Test for existence and then prompt to either create another collection or skip the
        // creation step
        if (CLIUtils.safeCheckCollectionExists(solrUrl, collectionName, credentials)) {
          echo("\nCollection '" + collectionName + "' already exists!");
          int oneOrTwo =
              promptForInt(
                  readInput,
                  "Do you want to re-use the existing collection or create a new one? Enter 1 to reuse, 2 to create new [1]: ",
                  "a 1 or 2",
                  1,
                  1,
                  2);
          if (oneOrTwo == 1) {
            return collectionName;
          } else {
            continue;
          }
        } else {
          break; // user selected a collection that doesn't exist ... proceed on
        }
      }

      numShards =
          promptForInt(
              readInput,
              "How many shards would you like to split " + collectionName + " into? [2]",
              "a shard count",
              2,
              1,
              4);

      replicationFactor =
          promptForInt(
              readInput,
              "How many replicas per shard would you like to create? [2] ",
              "a replication factor",
              2,
              1,
              4);

      echo(
          "Please choose a configuration for the "
              + collectionName
              + " collection, available options are:");
      String validConfigs = "_default or sample_techproducts_configs [" + cloudConfig + "] ";
      cloudConfig = prompt(readInput, validConfigs, cloudConfig);

      // validate the cloudConfig name
      while (!isValidConfig(configsetsDir, cloudConfig)) {
        echo(
            cloudConfig
                + " is not a valid configuration directory! Please choose a configuration for the "
                + collectionName
                + " collection, available options are:");
        cloudConfig = prompt(readInput, validConfigs, cloudConfig);
      }
    } else {
      // must verify if default collection exists
      if (CLIUtils.safeCheckCollectionExists(solrUrl, collectionName, credentials)) {
        echo(
            "\nCollection '"
                + collectionName
                + "' already exists! Skipping collection creation step.");
        return collectionName;
      }
    }

    // invoke the CreateTool
    String[] createArgs =
        new String[] {
          "--name", collectionName,
          "--shards", String.valueOf(numShards),
          "--replication-factor", String.valueOf(replicationFactor),
          "--conf-name", collectionName,
          "--conf-dir", cloudConfig,
          "--solr-url", solrUrl
        };

    // A freshly-formed cluster (especially one whose embedded ZooKeeper ensemble just grew, with
    // Overseer election on top of that) can still be settling in by the time we get here, even
    // with all its nodes live, so retry a few times before giving up.
    int attempts = 3;
    int createCode;
    do {
      CreateTool createTool = new CreateTool(runtime);
      createCode = createTool.runTool(SolrCLI.processCommandLineArgs(createTool, createArgs));
      if (createCode == 0) break;
      // A failed attempt (e.g. a timeout while the cluster settled) may still have created it.
      if (CLIUtils.safeCheckCollectionExists(solrUrl, collectionName, credentials)) {
        echo("\nCollection '" + collectionName + "' was created despite the error; continuing.");
        createCode = 0;
        break;
      }
      attempts--;
      if (attempts > 0) {
        echo("\nRetrying collection creation, cluster may still be settling in ...");
        try {
          TimeUnit.SECONDS.sleep(5);
        } catch (InterruptedException ie) {
          Thread.currentThread().interrupt();
          break;
        }
      }
    } while (attempts > 0);

    if (createCode != 0)
      throw new Exception(
          "Failed to create collection using command: " + Arrays.asList(createArgs));

    return collectionName;
  }

  protected boolean isValidConfig(Path configsetsDir, String config) {
    Path configDir = configsetsDir.resolve(config);
    if (Files.isDirectory(configDir)) return true;

    // not a built-in configset ... maybe it's a custom directory?
    configDir = Path.of(config);
    return Files.isDirectory(configDir);
  }

  protected Map<String, Object> getNodeStatus(String solrUrl, String credentials, int maxWaitSecs)
      throws Exception {
    StatusTool statusTool = new StatusTool(runtime);
    echoIfVerbose("\nChecking status of Solr at " + solrUrl + " ...");

    URI solrURI = new URI(solrUrl);
    Map<String, Object> nodeStatus =
        statusTool.waitToSeeSolrUp(solrUrl, credentials, maxWaitSecs, TimeUnit.SECONDS);
    nodeStatus.put("baseUrl", solrUrl);
    CharArr arr = new CharArr();
    new JSONWriter(arr, 2).write(nodeStatus);
    String mode = (nodeStatus.get("cloud") != null) ? "cloud" : "standalone";

    echoIfVerbose(
        "\nSolr is running on " + solrURI.getPort() + " in " + mode + " mode with status:\n" + arr);

    return nodeStatus;
  }

  protected Path setupSolrHomeDir(Path serverDir, Path solrHomeParentDir, String dirName)
      throws IOException {
    Path solrXml = serverDir.resolve("solr").resolve("solr.xml");
    if (!Files.isRegularFile(solrXml))
      throw new IllegalArgumentException(
          "Value of --server-dir option is invalid! " + solrXml.toAbsolutePath() + " not found!");

    Path zooCfg = serverDir.resolve("solr").resolve("zoo.cfg");
    if (!Files.isRegularFile(zooCfg))
      throw new IllegalArgumentException(
          "Value of --server-dir option is invalid! " + zooCfg.toAbsolutePath() + " not found!");

    Path solrHomeDir = solrHomeParentDir.resolve(dirName).resolve("solr");
    if (!Files.isDirectory(solrHomeDir)) {
      echo("Creating Solr home directory " + solrHomeDir);
      Files.createDirectories(solrHomeDir);
    } else {
      echo("Solr home directory " + solrHomeDir.toAbsolutePath() + " already exists.");
    }

    copyIfNeeded(solrXml, solrHomeDir.resolve("solr.xml"));
    copyIfNeeded(zooCfg, solrHomeDir.resolve("zoo.cfg"));

    return solrHomeDir.getParent();
  }

  protected void copyIfNeeded(Path src, Path dest) throws IOException {
    if (!Files.isRegularFile(dest)) Files.copy(src, dest);

    if (!Files.isRegularFile(dest))
      throw new IllegalStateException("Required file " + dest.toAbsolutePath() + " not found!");
  }

  /** The unknown options that are not {@code -D} system properties; picocli would reject these. */
  List<String> unknownOptions() {
    return unmatchedOpts.stream().filter(opt -> !opt.startsWith("-D")).toList();
  }

  /**
   * The positional arguments followed by the {@code -D} options, the order commons-cli gives them.
   */
  String[] picocliExtraArgs() {
    List<String> extra = new ArrayList<>(Arrays.asList(extraArgsOpt));
    unmatchedOpts.stream().filter(opt -> opt.startsWith("-D")).forEach(extra::add);
    return extra.toArray(new String[0]);
  }

  @Override
  public int callTool() throws Exception {
    List<String> unknown = unknownOptions();
    if (!unknown.isEmpty()) {
      // What picocli does for an unknown option it parses itself; thrown from here it would be a
      // stack trace and exit code 1 instead.
      java.io.PrintWriter err = spec.commandLine().getErr();
      err.println("Unknown option: '" + unknown.getFirst() + "'");
      spec.commandLine().usage(err);
      err.flush();
      return picocli.CommandLine.ExitCode.USAGE;
    }
    String[] extraArgs = picocliExtraArgs();
    if (noPromptOpt && scriptInputsOpt != null) {
      throw new IllegalArgumentException(
          "Cannot use both --no-prompt and --script-inputs options together. "
              + "Use --no-prompt to accept defaults, or --script-inputs to provide specific values.");
    }

    this.urlScheme = urlSchemeOpt;
    String exampleType = exampleOpt;

    initDirs(serverDirOpt, scriptOpt, exampleDirOpt, solrHomeOpt, exampleType);

    echoIfVerbose(
        "Running with\nserverDir="
            + serverDir.toAbsolutePath()
            + ",\nexampleDir="
            + exampleDir.toAbsolutePath()
            + ",\nsolrHomeDir="
            + solrHomeDir.toAbsolutePath()
            + "\nscript="
            + script);

    if (!"cloud".equals(exampleType)
        && !"secure".equals(exampleType)
        && !"techproducts".equals(exampleType)
        && !"schemaless".equals(exampleType)
        && !"films".equals(exampleType)) {
      throw new IllegalArgumentException(
          "Unsupported example "
              + exampleType
              + "! Please choose one of: cloud, secure, schemaless, techproducts, or films");
    }

    validatePort(port);

    StartSolrParams startParams =
        new StartSolrParams(
            exampleType, hostOpt, memoryOpt, jvmOptsOpt, forceOpt, null, readExtraArgs(extraArgs));

    if ("cloud".equals(exampleType)) {
      runCloudExample(
          new CloudExampleParams(noPromptOpt, scriptInputsOpt, zkHost, port, startParams));
    } else if ("secure".equals(exampleType)) {
      runSecureExample(
          new CloudExampleParams(noPromptOpt, scriptInputsOpt, zkHost, port, startParams),
          userManagedOpt);
    } else {
      runExample(new RunExampleParams(!userManagedOpt, zkHost, port, startParams));
    }
    return 0;
  }

  protected boolean isPortAvailable(int port) {
    try (Socket s = new Socket("localhost", port)) {
      assert s != null; // To allow compilation.
      return false;
    } catch (IOException e) {
      return true;
    }
  }

  protected Integer promptForPort(Scanner s, int node, String prompt, Integer defVal) {
    return promptForInt(s, prompt, "a port for node " + node, defVal, null, null);
  }

  protected Integer promptForInt(
      Scanner s, String prompt, String label, Integer defVal, Integer min, Integer max) {
    Integer inputAsInt = null;

    String value = prompt(s, prompt, null /* default is null since we handle that here */);
    if (value != null) {
      int attempts = 3;
      while (value != null && --attempts > 0) {
        try {
          inputAsInt = Integer.valueOf(value);

          if (min != null) {
            if (inputAsInt < min) {
              value =
                  prompt(
                      s,
                      String.format(
                          Locale.ROOT,
                          PROMPT_NUMBER_TOO_SMALL,
                          inputAsInt,
                          label,
                          min,
                          max,
                          defVal));
              inputAsInt = null;
              continue;
            }
          }

          if (max != null) {
            if (inputAsInt > max) {
              value =
                  prompt(
                      s,
                      String.format(
                          Locale.ROOT,
                          PROMPT_NUMBER_TOO_LARGE,
                          inputAsInt,
                          label,
                          min,
                          max,
                          defVal));
              inputAsInt = null;
            }
          }

        } catch (NumberFormatException nfe) {
          if (isVerbose()) echo(value + " is not a number!");

          if (min != null && max != null) {
            value =
                prompt(
                    s,
                    String.format(
                        Locale.ROOT, PROMPT_FOR_NUMBER_IN_RANGE, label, min, max, defVal));
          } else {
            value = prompt(s, String.format(Locale.ROOT, PROMPT_FOR_NUMBER, label, defVal));
          }
        }
      }
      if (attempts == 0 && inputAsInt == null)
        echo("Too many failed attempts! Going with default value " + defVal);
    }

    return (inputAsInt != null) ? inputAsInt : defVal;
  }

  /** A scanner reading from {@link #userInput}, for interactive (non-script-input) prompting. */
  private Scanner userInputScanner() {
    return new Scanner(userInput, StandardCharsets.UTF_8);
  }

  protected String prompt(Scanner s, String prompt) {
    return prompt(s, prompt, null);
  }

  protected String prompt(Scanner s, String prompt, String defaultValue) {
    echo(prompt);
    String nextInput;
    if (usingScriptInputs) {
      // Reading from script-inputs option - use next() instead of nextLine()
      nextInput = s.hasNext() ? s.next() : null;
      // Echo the value being used from script inputs
      if (nextInput != null) {
        echo(nextInput);
      }
    } else {
      // Reading from user input - use nextLine()
      nextInput = s.nextLine();
    }
    if (nextInput != null) {
      nextInput = nextInput.trim();
      // Remove quotes if present (for values like "gettingstarted")
      if (nextInput.startsWith("\"") && nextInput.endsWith("\"")) {
        nextInput = nextInput.substring(1, nextInput.length() - 1);
      }
      if (nextInput.isEmpty()) nextInput = null;
    }
    return (nextInput != null) ? nextInput : defaultValue;
  }
}
