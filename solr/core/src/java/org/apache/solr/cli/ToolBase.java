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

import com.fasterxml.jackson.core.JsonProcessingException;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeoutException;
import org.apache.commons.cli.OptionGroup;
import org.apache.commons.cli.Options;
import org.apache.solr.client.solrj.request.json.JacksonContentWriter;
import org.apache.solr.common.SolrException;
import org.apache.solr.util.StartupLoggingUtils;
import picocli.CommandLine;

/**
 * Base class for {@code bin/solr} tools.
 *
 * <p>Two command line parsers are supported while the migration from commons-cli to picocli is in
 * progress: {@link #runImpl} serves the commons-cli path and {@link #callTool()} serves the picocli
 * path. {@link #callTool()} is deliberately abstract so that every tool has to state which of the
 * two it supports; tools that have not been ported yet throw {@link UnsupportedOperationException}
 * from it, and are not registered as picocli subcommands.
 */
public abstract class ToolBase implements Tool, Callable<Integer> {
  @CommandLine.Mixin private HelpMixin helpMixin;

  @CommandLine.Option(
      names = {"-v", "--verbose"},
      description = "Enable verbose mode.")
  private boolean verbose = false;

  protected final ToolRuntime runtime;

  protected ToolBase(ToolRuntime runtime) {
    this.runtime = runtime;
  }

  /** Is this tool being run in a verbose mode? */
  protected boolean isVerbose() {
    return verbose;
  }

  protected void echoIfVerbose(final String msg) {
    if (verbose) {
      echo(msg);
    }
  }

  protected void echoIfVerbose(Object response) throws JsonProcessingException {
    if (verbose && response != null) {
      echo(
          JacksonContentWriter.DEFAULT_MAPPER
              .writerWithDefaultPrettyPrinter()
              .writeValueAsString(response));
    }
  }

  protected void echo(final String msg) {
    runtime.println(msg);
  }

  @Override
  public Options getOptions() {
    return new Options()
        .addOption(CommonCLIOptions.HELP_OPTION)
        .addOption(CommonCLIOptions.VERBOSE_OPTION);
  }

  @Override
  public ToolRuntime getRuntime() {
    return runtime;
  }

  /**
   * Provides the connection options for CLI Tools: {@code --solr-url}, {@code --zk-host}, and the
   * unified {@code --solr-connection} (which accepts either form).
   *
   * @return OptionGroup that enforces only one of the connection options is supplied.
   * @deprecated Only used by the commons-cli parser. Picocli tools mix in {@code ConnectionOptions}
   *     instead.
   */
  @Deprecated
  public OptionGroup getConnectionOptions() {
    OptionGroup optionGroup = new OptionGroup();
    optionGroup.addOption(CommonCLIOptions.SOLR_URL_OPTION);
    optionGroup.addOption(CommonCLIOptions.ZK_HOST_OPTION);
    optionGroup.addOption(CommonCLIOptions.SOLR_CONNECTION_OPTION);
    return optionGroup;
  }

  @Override
  public int runTool(org.apache.commons.cli.CommandLine cli) throws Exception {
    verbose = cli.hasOption(CommonCLIOptions.VERBOSE_OPTION);
    raiseLogLevelUnlessVerbose();

    int toolExitStatus = 0;
    try {
      runImpl(cli);
    } catch (Exception exc) {
      // since this is a CLI, spare the user the stacktrace
      String excMsg = errorMessage(exc);
      if (excMsg != null) {
        CLIO.err("\nERROR: " + excMsg + "\n");
        if (verbose) {
          exc.printStackTrace(CLIO.getErrStream());
        }
        toolExitStatus = 1;
      } else {
        throw exc;
      }
    }
    return toolExitStatus;
  }

  private void raiseLogLevelUnlessVerbose() {
    if (!verbose) {
      StartupLoggingUtils.changeLogLevel("WARN");
    }
  }

  // SolrZkClient wraps its initial connection timeout in a SolrException. Do not
  // mistake other timeouts (including timeouts after connecting) for this case.
  protected static boolean isZkConnectTimeout(Exception exc) {
    return exc instanceof SolrException
        && exc.getCause() instanceof TimeoutException
        && exc.getCause().getMessage() != null
        && exc.getCause()
            .getMessage()
            .startsWith("Timeout while waiting for Zookeeper Client to connect: ");
  }

  static String errorMessage(Exception exc) {
    if (isZkConnectTimeout(exc)) {
      // SolrZkClient appends a hint after the timeout when TLS settings explain the failure.
      String timeout = exc.getCause().getMessage();
      int hint = timeout.indexOf(" ms. ");
      if (hint > 0) {
        return timeout.substring(hint + " ms. ".length())
            + " ("
            + timeout.substring(0, hint + " ms".length())
            + ")";
      }
      return "ZooKeeper did not respond within the connection timeout. "
          + "Check that ZooKeeper is running and reachable; if it is embedded in Solr, "
          + "check that the Solr node hosting it is running. ("
          + exc.getCause().getMessage()
          + ")";
    }
    return exc.getMessage();
  }

  /**
   * @deprecated Implement {@link #callTool()} instead, which picocli invokes.
   */
  @Deprecated
  public abstract void runImpl(org.apache.commons.cli.CommandLine cli) throws Exception;

  /**
   * Called by picocli to execute the tool's logic.
   *
   * <p>Every tool must implement this. A tool that has not been ported to picocli yet should throw
   * {@link UnsupportedOperationException}, and must not be listed in {@link SolrCLI}'s {@code
   * subcommands}.
   */
  public abstract int callTool() throws Exception;

  /** Called by picocli for a tool invocation. Delegates to {@link #callTool()}. */
  @Override
  public Integer call() {
    raiseLogLevelUnlessVerbose();

    int toolExitStatus = 0;
    try {
      toolExitStatus = callTool();
    } catch (Exception exc) {
      // since this is a CLI, spare the user the stacktrace
      String excMsg = errorMessage(exc);
      if (excMsg != null) {
        CLIO.err("\nERROR: " + excMsg + "\n");
        if (verbose) {
          exc.printStackTrace(CLIO.getErrStream());
        }
        toolExitStatus = 1;
      } else {
        throw new RuntimeException(exc);
      }
    }
    return toolExitStatus;
  }
}
