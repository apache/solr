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
package org.apache.solr.docker;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.apache.solr.common.util.ExecutorUtil;
import org.apache.solr.common.util.SolrNamedThreadFactory;
import org.junit.Test;

/**
 * How long a JVM lives on after {@code main} returns without closing its {@code HttpJdkSolrClient}.
 * The client's own pools use non-daemon threads, which keep the JVM alive until they time out.
 */
public class HttpJdkSolrClientJvmExitTest extends HttpJdkSolrClientExecutorsTestCase {

  private static final String MAIN_RETURNS = "main returns";

  /** Half the 60 s keep-alive of the client's own pools: clearly not waiting for them. */
  private static final double PROMPT_EXIT_SECONDS = 30;

  private static final long CHILD_TIMEOUT_SECONDS = 180;

  private record Exit(ExecutorKind executor, ExecutorKind body, Future<Double> seconds) {}

  /** Sends one update and returns from main without closing the client. */
  public static class Child {
    @SuppressWarnings("resource")
    public static void main(String[] args) throws Exception {
      var client =
          newClient(
              args[0],
              ExecutorKind.valueOf(args[1]).newExecutor(),
              ExecutorKind.valueOf(args[2]).newExecutor());
      String tag = args[1] + "_" + args[2];
      update(tag, tag, 100, () -> {}).process(client);
      System.out.println(MAIN_RETURNS);
    }
  }

  @Test
  public void testJvmExitWithoutClose() throws Exception {
    addReportLine(
        String.format(Locale.ROOT, "%-9s %-20s %8s", "executor", "requestBodyExecutor", "exit s"));
    int kinds = ExecutorKind.values().length;
    // At the same time, because the slow combinations take a minute each.
    ExecutorService watchers =
        ExecutorUtil.newMDCAwareFixedThreadPool(
            kinds * kinds, new SolrNamedThreadFactory("child-watcher"));
    List<Exit> exits = new ArrayList<>();
    Queue<Process> children = new ConcurrentLinkedQueue<>();
    try {
      for (ExecutorKind executor : ExecutorKind.values()) {
        for (ExecutorKind body : ExecutorKind.values()) {
          exits.add(
              new Exit(
                  executor, body, watchers.submit(() -> secondsToExit(executor, body, children))));
        }
      }
      for (Exit exit : exits) {
        exit.seconds().get(CHILD_TIMEOUT_SECONDS, TimeUnit.SECONDS);
      }
    } finally {
      // Also ends the wait of a watcher whose child hangs.
      children.forEach(Process::destroyForcibly);
      ExecutorUtil.shutdownAndAwaitTermination(watchers);
    }

    for (Exit exit : exits) {
      addReportLine(
          String.format(
              Locale.ROOT, "%-9s %-20s %8.1f", exit.executor(), exit.body(), exit.seconds().get()));
    }
    writeReport("jvm-exit.txt", "JVM exit after main returns without close()");

    for (Exit exit : exits) {
      if (exit.executor() != ExecutorKind.DEFAULT && exit.body() != ExecutorKind.DEFAULT) {
        double seconds = exit.seconds().get();
        assertTrue(
            exit.executor() + "/" + exit.body() + " held up the JVM's exit for " + seconds + " s",
            seconds < PROMPT_EXIT_SECONDS);
      }
    }
  }

  private static double secondsToExit(
      ExecutorKind executor, ExecutorKind body, Queue<Process> children) throws Exception {
    String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
    Process child =
        new ProcessBuilder(
                java,
                "-cp",
                System.getProperty("java.class.path"),
                Child.class.getName(),
                solr.getBaseUrl(),
                executor.name(),
                body.name())
            .redirectErrorStream(true)
            .start();
    children.add(child);
    try (var output =
        new BufferedReader(new InputStreamReader(child.getInputStream(), StandardCharsets.UTF_8))) {
      var log = new StringBuilder();
      String line;
      while ((line = output.readLine()) != null && !line.equals(MAIN_RETURNS)) {
        log.append(line).append('\n');
      }
      long mainReturned = System.nanoTime();
      assertNotNull("child failed:\n" + log, line);
      child.waitFor();
      double seconds = (System.nanoTime() - mainReturned) / 1e9;
      assertEquals("child failed:\n" + log, 0, child.exitValue());
      return seconds;
    } finally {
      child.destroyForcibly();
    }
  }
}
