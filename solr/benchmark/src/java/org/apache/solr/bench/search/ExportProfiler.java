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
import jdk.jfr.consumer.RecordedThread;
import jdk.jfr.consumer.RecordingFile;
import org.apache.solr.common.util.SuppressForbidden;
import org.openjdk.jmh.annotations.Mode;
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
 * assigned to a {@link Stage}. The results per thread are:
 *
 * <ul>
 *   <li>{@code waiting.queue}: parked, waiting for the other thread
 *   <li>{@code waiting.other}: parked for another reason, such as a slow client
 *   <li>{@code running}: the rest of its lifetime. This is not CPU time. It includes garbage
 *       collection and the time that the thread waited for a CPU.
 *   <li>{@code running.<stage>}: an estimate, the share of the samples multiplied by {@code
 *       running}
 *   <li>{@code samples}: the number of samples behind the estimates. Average over many exports
 *       before comparing small stages.
 * </ul>
 *
 * <p>The profiler adds some overhead, so compare total times without it. Usage: {@code ./jmh.sh
 * ExportVariants -prof org.apache.solr.bench.search.ExportProfiler}
 */
@SuppressForbidden(reason = "JFR is needed to profile, and jdk.jfr is a supported JDK module")
public class ExportProfiler implements InternalProfiler {

  private static final Duration SAMPLE_PERIOD = Duration.ofMillis(10);
  private static final String SAMPLE = "jdk.ExecutionSample";
  private static final String PARK = "jdk.ThreadPark";
  private static final String THREAD_START = "jdk.ThreadStart";
  private static final String THREAD_END = "jdk.ThreadEnd";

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
    /** Matched by the innermost frames, because the codec is also at the bottom of each stack. */
    ENCODE,
    /** Ordering and keeping the values of a batch that is loaded in index order. */
    LOAD_BATCH("ExportVariantWriter.load"),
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
        if (stage == ENCODE && encodes(stack)) return stage;
        for (String frame : stage.frames) {
          if (stack.stream().anyMatch(name -> name.contains(frame))) {
            return stage;
          }
        }
      }
      return OTHER;
    }

    private static boolean encodes(List<String> stack) {
      for (String name : stack) {
        if (name.startsWith("JavaBinCodec") || name.startsWith("FastOutputStream.")) return true;
        if (name.startsWith("Export") || name.contains("FieldWriter.")) return false;
      }
      return false;
    }
  }

  private Recording recording;

  @Override
  public String getDescription() {
    return "Waiting time and stages of the export threads, from JFR";
  }

  @Override
  public void beforeIteration(BenchmarkParams benchmarkParams, IterationParams iterationParams) {
    // One recording must cover exactly one export. The first iteration also exports a reference.
    if (benchmarkParams.getMode() != Mode.SingleShotTime
        || benchmarkParams.getThreads() != 1
        || benchmarkParams.getWarmup().getCount() < 1
        || benchmarkParams.getMeasurement().getBatchSize() != 1) {
      throw new IllegalArgumentException(
          "ExportProfiler needs single-shot mode, one thread, a batch size of 1 and a warm-up");
    }
    if (iterationParams.getType() == IterationType.WARMUP) return;
    Recording started = new Recording();
    try {
      started.enable(SAMPLE).withPeriod(SAMPLE_PERIOD);
      started.enable(PARK).withThreshold(Duration.ZERO).withStackTrace();
      started.enable(THREAD_START).withoutStackTrace();
      started.enable(THREAD_END);
      started.start();
    } catch (RuntimeException e) {
      started.close();
      throw e;
    }
    recording = started;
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
        double exportMs =
            result.getPrimaryResult().getScore() * benchmarkParams.getTimeUnit().toNanos(1) / 1e6;
        return summarize(RecordingFile.readAllEvents(file), exportMs);
      } finally {
        Files.delete(file);
      }
    } catch (IOException e) {
      throw new IllegalStateException("Cannot read the export recording", e);
    }
  }

  private static List<ScalarResult> summarize(List<RecordedEvent> events, double exportMs) {
    Activity reader = new Activity();
    Activity writer = new Activity();
    Instant readerStart = null;
    Instant readerEnd = null;
    for (RecordedEvent event : events) {
      switch (event.getEventType().getName()) {
        case THREAD_START -> {
          if (isReader(event.getThread("thread"))) readerStart = event.getStartTime();
        }
        case THREAD_END -> {
          if (isReader(event.getThread("thread"))) readerEnd = event.getStartTime();
        }
        case SAMPLE, PARK -> {
          boolean sample = event.getEventType().getName().equals(SAMPLE);
          RecordedThread thread = sample ? event.getThread("sampledThread") : event.getThread();
          List<String> stack = stack(event);
          Role role = role(thread == null ? null : thread.getJavaName(), stack);
          if (role == null) continue;
          Activity activity = role == Role.READER ? reader : writer;
          if (sample) {
            activity.addSample(Stage.of(stack));
          } else {
            activity.addWait(event.getDuration(), stack);
          }
        }
        default -> {} // JFR can add events from other active recordings
      }
    }
    double readerMs = 0; // the single-threaded variant has no reader
    if (readerStart != null && readerEnd != null) {
      readerMs = Duration.between(readerStart, readerEnd).toNanos() / 1e6;
    }
    List<ScalarResult> results = new ArrayList<>();
    reader.report(Role.READER, readerMs, results);
    writer.report(Role.WRITER, exportMs, results);
    return results;
  }

  private static List<String> stack(RecordedEvent event) {
    if (event.getStackTrace() == null) return List.of();
    return event.getStackTrace().getFrames().stream()
        .map(
            frame -> {
              String type = frame.getMethod().getType().getName();
              return type.substring(type.lastIndexOf('.') + 1) + "." + frame.getMethod().getName();
            })
        .toList();
  }

  private static boolean isReader(RecordedThread thread) {
    return thread != null && role(thread.getJavaName(), List.of()) == Role.READER;
  }

  /** Returns null for threads and work that do not belong to the export, such as the query. */
  static Role role(String thread, List<String> stack) {
    if (thread != null && (thread.contains("ExportBuffers") || thread.contains("ExportReader"))) {
      return Role.READER;
    }
    return stack.contains("ExportWriter._write") ? Role.WRITER : null;
  }

  /** The samples and waits of one thread during one export. */
  static final class Activity {
    private final Map<Stage, Integer> samples = new EnumMap<>(Stage.class);
    private int totalSamples;
    private Duration queueWait = Duration.ZERO;
    private Duration otherWait = Duration.ZERO;

    void addSample(Stage stage) {
      samples.merge(stage, 1, Integer::sum);
      totalSamples++;
    }

    void addWait(Duration duration, List<String> stack) {
      if (stack.stream().anyMatch(name -> name.startsWith("ArrayBlockingQueue."))) {
        queueWait = queueWait.plus(duration);
      } else {
        otherWait = otherWait.plus(duration);
      }
    }

    /** Always reports every stage, because JMH averages over the exports that have a value. */
    void report(Role role, double lifetimeMs, List<ScalarResult> results) {
      double queueMs = queueWait.toNanos() / 1e6;
      double otherMs = otherWait.toNanos() / 1e6;
      double runningMs = Math.max(0, lifetimeMs - queueMs - otherMs);
      results.add(result(role, "waiting.queue", queueMs, "ms/op"));
      results.add(result(role, "waiting.other", otherMs, "ms/op"));
      results.add(result(role, "running", runningMs, "ms/op"));
      results.add(result(role, "samples", totalSamples, "samples/op"));
      for (Stage stage : Stage.values()) {
        double share =
            totalSamples == 0 ? 0 : samples.getOrDefault(stage, 0) / (double) totalSamples;
        String name = "running." + stage.name().toLowerCase(Locale.ROOT);
        results.add(result(role, name, share * runningMs, "ms/op"));
      }
    }

    private static ScalarResult result(Role role, String name, double value, String unit) {
      String label = "export." + role.name().toLowerCase(Locale.ROOT) + "." + name;
      return new ScalarResult(label, value, unit, AggregationPolicy.AVG);
    }
  }
}
