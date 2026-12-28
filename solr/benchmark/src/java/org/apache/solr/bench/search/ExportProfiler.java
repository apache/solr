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
package org.apache.solr.bench.search;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.EnumMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import jdk.jfr.Recording;
import jdk.jfr.consumer.RecordedEvent;
import jdk.jfr.consumer.RecordingFile;
import org.apache.solr.common.util.SuppressForbidden;
import org.openjdk.jmh.infra.BenchmarkParams;
import org.openjdk.jmh.infra.IterationParams;
import org.openjdk.jmh.profile.InternalProfiler;
import org.openjdk.jmh.results.AggregationPolicy;
import org.openjdk.jmh.results.IterationResult;
import org.openjdk.jmh.results.Result;
import org.openjdk.jmh.results.ScalarResult;
import org.openjdk.jmh.runner.IterationType;

/**
 * Shows which thread of {@link ExportVariants} limits an export and where it spends its time. Each
 * measured export is recorded with JFR, and the samples of the reading and the writing thread are
 * assigned to a {@link Stage}. Stage times are estimates: the share of the samples of a thread,
 * multiplied by the time that it was not waiting.
 *
 * <p>Usage: {@code ./jmh.sh ExportVariants -prof org.apache.solr.bench.search.ExportProfiler}
 */
@SuppressForbidden(reason = "JFR is needed to profile, and jdk.jfr is a supported JDK module")
public class ExportProfiler implements InternalProfiler {

  private static final Duration SAMPLE_PERIOD = Duration.ofMillis(10);

  enum Role {
    READER,
    WRITER
  }

  /** What a thread was doing, in the order in which a stack trace is matched. */
  enum Stage {
    SORT_HEAP("SortQueue."),
    SORT_SCAN("SegmentIterator.topDocs"),
    MERGE("MergeIterator.next"),
    QUERY_LIMITS("QueryLimits"),
    STRING_LOOKUP(".lookupOrd"),
    CREATE_ITERATOR(
        "Reader.getNumericDocValues",
        "Reader.getSortedDocValues",
        "Reader.getSortedNumericDocValues",
        "Reader.getSortedSetDocValues"),
    ADVANCE_ITERATOR("FieldDocValuesSupplier.getDocValues"),
    OTHER;

    private final String[] frames;

    Stage(String... frames) {
      this.frames = frames;
    }

    /**
     * @param stack simple class and method names, for example {@code SortQueue.pop}
     */
    static Stage of(List<String> stack) {
      for (Stage stage : values()) {
        for (String frame : stage.frames) {
          if (stack.stream().anyMatch(name -> name.contains(frame))) {
            return stage;
          }
        }
      }
      return OTHER;
    }
  }

  private Recording recording;

  @Override
  public String getDescription() {
    return "Waiting time and stages of the export threads, from JFR";
  }

  @Override
  public void beforeIteration(BenchmarkParams benchmarkParams, IterationParams iterationParams) {
    if (iterationParams.getType() == IterationType.WARMUP) return;
    recording = new Recording();
    recording.enable("jdk.ExecutionSample").withPeriod(SAMPLE_PERIOD);
    recording.enable("jdk.ThreadPark").withThreshold(Duration.ZERO).withStackTrace();
    recording.start();
  }

  @Override
  public Collection<? extends Result<?>> afterIteration(
      BenchmarkParams benchmarkParams, IterationParams iterationParams, IterationResult result) {
    if (recording == null) return List.of();
    try (Recording finished = recording) {
      recording = null;
      finished.stop();
      Path file = Files.createTempFile("export", ".jfr");
      try {
        finished.dump(file);
        return summarize(RecordingFile.readAllEvents(file));
      } finally {
        Files.delete(file);
      }
    } catch (IOException e) {
      throw new IllegalStateException("Cannot read the export recording", e);
    }
  }

  private static List<ScalarResult> summarize(List<RecordedEvent> events) {
    Map<Role, Activity> activities = new EnumMap<>(Role.class);
    for (Role role : Role.values()) {
      activities.put(role, new Activity());
    }
    for (RecordedEvent event : events) {
      if (event.getStackTrace() == null) continue;
      boolean sample = event.getEventType().getName().equals("jdk.ExecutionSample");
      var thread = sample ? event.getThread("sampledThread") : event.getThread();
      List<String> stack =
          event.getStackTrace().getFrames().stream()
              .map(
                  frame -> {
                    String type = frame.getMethod().getType().getName();
                    return type.substring(type.lastIndexOf('.') + 1)
                        + "."
                        + frame.getMethod().getName();
                  })
              .toList();
      Role role = role(thread == null ? null : thread.getJavaName(), stack);
      if (role == null) continue;
      Activity activity = activities.get(role);
      activity.extend(event.getStartTime(), event.getEndTime());
      if (sample) {
        activity.addSample(Stage.of(stack));
      } else {
        activity.addWait(event.getDuration());
      }
    }
    List<ScalarResult> results = new ArrayList<>();
    activities.forEach((role, activity) -> activity.report(role, results));
    return results;
  }

  /** Returns null for threads and work that do not belong to the export, such as the query. */
  static Role role(String thread, List<String> stack) {
    if (thread != null && (thread.contains("ExportBuffers") || thread.contains("ExportReader"))) {
      return Role.READER;
    }
    return stack.contains("ExportWriter._write") ? Role.WRITER : null;
  }

  /** The samples and waits of one thread during one export. */
  private static final class Activity {
    private final Map<Stage, Integer> samples = new EnumMap<>(Stage.class);
    private int totalSamples;
    private Duration waiting = Duration.ZERO;
    private Instant start = Instant.MAX;
    private Instant end = Instant.MIN;

    void extend(Instant eventStart, Instant eventEnd) {
      if (eventStart.isBefore(start)) start = eventStart;
      if (eventEnd.isAfter(end)) end = eventEnd;
    }

    void addSample(Stage stage) {
      samples.merge(stage, 1, Integer::sum);
      totalSamples++;
    }

    void addWait(Duration duration) {
      waiting = waiting.plus(duration);
    }

    /** Always reports every stage, because JMH averages over the exports that have a value. */
    void report(Role role, List<ScalarResult> results) {
      double waitingMs = waiting.toNanos() / 1e6;
      double busyMs =
          totalSamples == 0
              ? 0
              : Math.max(0, Duration.between(start, end).toNanos() / 1e6 - waitingMs);
      results.add(result(role, "waiting", waitingMs));
      results.add(result(role, "busy", busyMs));
      for (Stage stage : Stage.values()) {
        double share =
            totalSamples == 0 ? 0 : samples.getOrDefault(stage, 0) / (double) totalSamples;
        results.add(result(role, "busy." + stage.name().toLowerCase(Locale.ROOT), share * busyMs));
      }
    }

    private static ScalarResult result(Role role, String name, double ms) {
      String label = "export." + role.name().toLowerCase(Locale.ROOT) + "." + name;
      return new ScalarResult(label, ms, "ms/op", AggregationPolicy.AVG);
    }
  }
}
