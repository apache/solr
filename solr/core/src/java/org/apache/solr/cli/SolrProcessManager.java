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

import static org.apache.solr.servlet.CoreContainerProvider.SOLR_INSTALL_DIR;

import com.sun.jna.platform.win32.COM.COMUtils;
import com.sun.jna.platform.win32.COM.WbemcliUtil.WmiQuery;
import com.sun.jna.platform.win32.COM.WbemcliUtil.WmiResult;
import com.sun.jna.platform.win32.Ole32;
import java.io.IOException;
import java.lang.invoke.MethodHandles;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.lucene.util.Constants;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.util.EnvUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Class to interact with Solr OS processes */
public class SolrProcessManager {
  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

  private static final String STOP_PORT_ARG = "-DSTOP.PORT=";

  private final Map<Long, SolrProcess> pidProcessMap;
  private final Map<Integer, SolrProcess> portProcessMap;
  private final Path pidDir;
  private static final Pattern pidFilePattern = Pattern.compile("^solr-([0-9]+)\\.(pid|port)$");

  /**
   * System property ({@code solr.process.scan.marker}, or the {@code SOLR_PROCESS_SCAN_MARKER}
   * environment variable) restricting process discovery to Solr nodes whose command line contains
   * the given string. Unset by default, in which case every Solr node on the host is discovered.
   *
   * <p>For automated tests: discovery is host-wide by nature, so without this a test asserting on
   * the set of running nodes also sees a developer's own Solr or another suite sharing a CI
   * machine. A harness sets this to a value unique to itself and starts its nodes carrying the same
   * marker, via {@code SOLR_OPTS_INTERNAL}.
   *
   * <p>While it is set, a PID file belonging to a node without the marker counts as stale and is
   * removed by {@link #scanSolrPidFiles()}. A marker therefore scopes a PID directory, not just a
   * scan: whoever sets one must also point its nodes at a PID directory of their own, as the CATS
   * harness does with {@code SOLR_PID_DIR}. Nodes that share a PID directory must share the marker,
   * or run with none, or a live node outside the marker loses its PID file.
   */
  public static final String PROCESS_SCAN_MARKER = "solr.process.scan.marker";

  private static final Map<Long, String> pidToWindowsCommandLineMap = new HashMap<>();

  public SolrProcessManager() {
    if (Constants.WINDOWS) {
      pidToWindowsCommandLineMap.putAll(commandLinesWindows());
    }

    String scanMarker = EnvUtils.getProperty(PROCESS_SCAN_MARKER);
    pidProcessMap =
        ProcessHandle.allProcesses()
            .filter(p -> p.info().command().orElse("").contains("java"))
            .filter(p -> commandLine(p).orElse("").contains("-Dsolr.port.listen="))
            .filter(p -> scanMarker == null || commandLine(p).orElse("").contains(scanMarker))
            .collect(
                Collectors.toUnmodifiableMap(
                    ProcessHandle::pid,
                    ph -> {
                      int port = parsePortFromProcess(ph).orElseThrow();
                      return new SolrProcess(
                          ph.pid(), port, parseStopPortFromProcess(ph), isProcessSsl(ph));
                    }));
    portProcessMap =
        pidProcessMap.values().stream().collect(Collectors.toUnmodifiableMap(p -> p.port, p -> p));
    String solrInstallDir = EnvUtils.getProperty(SOLR_INSTALL_DIR);
    pidDir =
        Path.of(
            EnvUtils.getProperty(
                "solr.pid.dir",
                solrInstallDir != null
                    ? solrInstallDir + "/bin"
                    : System.getProperty("java.io.tmpdir")));
  }

  public boolean isRunningWithPort(Integer port) {
    return portProcessMap.containsKey(port);
  }

  public boolean isRunningWithPid(Long pid) {
    return pidProcessMap.containsKey(pid);
  }

  public Optional<SolrProcess> processForPort(Integer port) {
    return portProcessMap.containsKey(port)
        ? Optional.of(portProcessMap.get(port))
        : Optional.empty();
  }

  /** Return the SolrProcess for a given PID, if it is running */
  public Optional<SolrProcess> getProcessForPid(Long pid) {
    return pidProcessMap.containsKey(pid) ? Optional.of(pidProcessMap.get(pid)) : Optional.empty();
  }

  /**
   * Scans the PID directory for Solr PID files and returns a list of SolrProcesses for each running
   * Solr instance. If a PID file is found but no process is running, the PID file is deleted. On
   * Windows, the file is a 'PORT' file containing the port number.
   *
   * @return a list of SolrProcesses for each running Solr instance
   */
  public Collection<SolrProcess> scanSolrPidFiles() throws IOException {
    if (!Files.isDirectory(pidDir)) {
      return List.of();
    }
    List<SolrProcess> processes = new ArrayList<>();
    try (Stream<Path> pidFiles =
        Files.list(pidDir)
            .filter(p -> pidFilePattern.matcher(p.getFileName().toString()).matches())) {
      for (Path p : pidFiles.toList()) {
        Optional<SolrProcess> process;
        if (p.toString().endsWith(".port")) {
          // On Windows, the file is a 'PORT' file containing the port number.
          Integer port = Integer.valueOf(Files.readAllLines(p).getFirst());
          process = processForPort(port);
        } else {
          // On Linux, the file is a 'PID' file containing the process ID.
          Long pid = Long.valueOf(Files.readAllLines(p).getFirst());
          process = getProcessForPid(pid);
        }
        if (process.isPresent()) {
          processes.add(process.get());
        } else {
          log.warn("PID file {} found, but no process running. Deleting PID file", p.getFileName());
          Files.deleteIfExists(p);
        }
      }
      return processes;
    }
  }

  public Collection<SolrProcess> getAllRunning() {
    return pidProcessMap.values();
  }

  private Optional<Integer> parsePortFromProcess(ProcessHandle ph) {
    Optional<String> portStr =
        arguments(ph).stream()
            .filter(a -> a.contains("-Dsolr.port.listen="))
            .map(s -> s.split("=")[1])
            .findFirst();
    return portStr.isPresent() ? portStr.map(Integer::parseInt) : Optional.empty();
  }

  /**
   * Finds the Jetty stop port of a running node from its last {@code -DSTOP.PORT} argument. Empty
   * if there is none or it is not a port that can be connected to, e.g. 0 (picked by Jetty) or -1
   * (disabled).
   */
  private OptionalInt parseStopPortFromProcess(ProcessHandle ph) {
    for (String arg : arguments(ph).reversed()) {
      // Arguments split from a Windows command line may still carry their quotes
      String unquoted = arg.startsWith("\"") ? arg.replace("\"", "") : arg;
      if (unquoted.startsWith(STOP_PORT_ARG)) {
        try {
          int stopPort = Integer.parseInt(unquoted.substring(STOP_PORT_ARG.length()));
          return stopPort > 0 && stopPort <= 65535 ? OptionalInt.of(stopPort) : OptionalInt.empty();
        } catch (NumberFormatException e) {
          return OptionalInt.empty();
        }
      }
    }
    return OptionalInt.empty();
  }

  private boolean isProcessSsl(ProcessHandle ph) {
    return arguments(ph).stream()
        .anyMatch(
            arg -> List.of("--module=https", "--module=ssl", "--module=ssl-reload").contains(arg));
  }

  /**
   * Gets the command line of a process as a string. For Windows, we need to fetch command lines
   * from WMI (see {@link #commandLinesWindows()}).
   *
   * @param ph the process handle
   * @return the command line of the process
   */
  private static Optional<String> commandLine(ProcessHandle ph) {
    if (!Constants.WINDOWS) {
      return ph.info().commandLine();
    } else {
      return Optional.ofNullable(pidToWindowsCommandLineMap.get(ph.pid()));
    }
  }

  /**
   * WMI columns to select from {@code Win32_Process}. The enum constant names are used verbatim as
   * the WQL {@code SELECT} column names (WQL is case-insensitive).
   */
  enum ProcessProperty {
    PROCESSID,
    COMMANDLINE
  }

  /**
   * Gets the command lines of all java processes on Windows by querying WMI ({@code Win32_Process})
   * through JNA. This avoids spawning an external PowerShell process.
   *
   * @return a map of process IDs to command lines
   */
  private static Map<Long, String> commandLinesWindows() {
    COMUtils.checkRC(Ole32.INSTANCE.CoInitializeEx(null, Ole32.COINIT_MULTITHREADED));
    try {
      // Filter to java processes in the WQL query itself; LIKE is case-insensitive in WMI, so this
      // matches processes named e.g. "java.exe" while letting WMI do the filtering.
      WmiResult<ProcessProperty> result =
          new WmiQuery<>("Win32_Process WHERE Name LIKE '%java%'", ProcessProperty.class).execute();
      Map<Long, String> pidToCommandLine = new HashMap<>();
      for (int i = 0; i < result.getResultCount(); i++) {
        Object commandLine = result.getValue(ProcessProperty.COMMANDLINE, i);
        Object processId = result.getValue(ProcessProperty.PROCESSID, i);
        // CommandLine can be null if the current user cannot read it for that process
        if (commandLine != null && processId != null) {
          pidToCommandLine.put(((Number) processId).longValue(), commandLine.toString());
        }
      }
      return pidToCommandLine;
    } catch (RuntimeException e) {
      throw new SolrException(
          SolrException.ErrorCode.SERVER_ERROR, "Error getting command lines for Windows", e);
    } finally {
      Ole32.INSTANCE.CoUninitialize();
    }
  }

  /**
   * Gets the arguments of a process as a list of strings. With workaround for Windows.
   *
   * @param ph the process handle
   * @return the arguments of the process
   */
  private static List<String> arguments(ProcessHandle ph) {
    if (!Constants.WINDOWS) {
      return Arrays.asList(ph.info().arguments().orElse(new String[] {}));
    } else {
      return Arrays.asList(commandLine(ph).orElse("").split("\\s+"));
    }
  }

  /**
   * Represents a running Solr process
   *
   * @param stopPort the Jetty stop port from the process arguments, empty if unknown
   */
  public record SolrProcess(long pid, int port, OptionalInt stopPort, boolean isHttps) {

    public String getLocalUrl() {
      return String.format(Locale.ROOT, "%s://localhost:%s/solr", isHttps ? "https" : "http", port);
    }
  }
}
