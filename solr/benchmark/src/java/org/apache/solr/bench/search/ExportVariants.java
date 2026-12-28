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

import static org.apache.solr.bench.BaseBenchState.log;
import static org.apache.solr.bench.Docs.docs;
import static org.apache.solr.bench.generators.SourceDSL.dates;
import static org.apache.solr.bench.generators.SourceDSL.doubles;
import static org.apache.solr.bench.generators.SourceDSL.integers;
import static org.apache.solr.bench.generators.SourceDSL.longs;
import static org.apache.solr.bench.generators.SourceDSL.strings;

import java.io.IOException;
import java.io.OutputStream;
import java.lang.management.ManagementFactory;
import java.lang.management.MemoryMXBean;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import java.util.zip.CRC32C;
import org.apache.solr.bench.Docs;
import org.apache.solr.bench.SolrBenchState;
import org.apache.solr.client.solrj.embedded.EmbeddedSolrServer;
import org.apache.solr.common.SolrInputDocument;
import org.apache.solr.common.params.CommonParams;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.common.util.EnvUtils;
import org.apache.solr.core.CoreContainer;
import org.apache.solr.core.NodeConfig;
import org.apache.solr.core.SolrCore;
import org.apache.solr.handler.export.ExportVariantWriter;
import org.apache.solr.handler.export.ExportVariantWriter.Variant;
import org.apache.solr.handler.export.ExportWriter;
import org.apache.solr.request.SolrQueryRequest;
import org.apache.solr.request.SolrQueryRequestBase;
import org.apache.solr.request.SolrRequestInfo;
import org.apache.solr.response.SolrQueryResponse;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Threads;
import org.openjdk.jmh.annotations.Warmup;

/**
 * Compares ways to pass documents between the reading and the writing thread of {@code /export}.
 * Each operation is one full export, without the query and without HTTP.
 *
 * <p>The index is built once per {@code numDocs} and kept in the work directory, so that all forks
 * and variants read the same segments. Delete {@code build/work/export-*} to build it again.
 */
@Fork(
    value = 3,
    jvmArgsAppend = {"-Xms4g", "-Xmx4g"})
@BenchmarkMode(Mode.SingleShotTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Warmup(iterations = 4)
@Measurement(iterations = 5)
@Threads(value = 1)
public class ExportVariants {

  private static final String NUMERIC_FIELDS = "f1_l_dv,f2_l_dv,f3_d_dv,f4_dt_dv";
  private static final String ALL_FIELDS = "uid_s_dv," + NUMERIC_FIELDS + ",f5_s_dv,f6_s_dv";

  /** What is exported, and in which order. */
  public enum Workload {
    /** Random access to cheap fields. */
    RANDOM_SORT_4_FIELDS("rnd_l_dv asc", NUMERIC_FIELDS),
    /** Random access to fields that include unique strings. */
    RANDOM_SORT_7_FIELDS("rnd_l_dv asc", ALL_FIELDS),
    STRING_SORT("low_s_dv asc,high_s_dv asc", "low_s_dv,high_s_dv,f1_l_dv,f2_l_dv"),
    /** The sort order is the index order. */
    INDEX_ORDER_SORT("seq_i_dv asc", ALL_FIELDS),
    /** The writing thread reads nothing from the index. */
    SORT_FIELD_ONLY("rnd_l_dv asc", "rnd_l_dv");

    final String sort;
    final String fl;

    Workload(String sort, String fl) {
      this.sort = sort;
      this.fl = fl;
    }
  }

  /**
   * Use -p client=RATE_20_MB for backpressure or -p client=HEAP for untimed live-heap diagnostics.
   */
  public enum Client {
    FAST,
    RATE_20_MB,
    HEAP
  }

  /** One shared index per size and a fresh request for each measured export. */
  @State(Scope.Benchmark)
  public static class BenchState {

    private static final String CORE = "export";
    private static final long DATA_SEED = 42;

    @Param public Variant variant;

    @Param("FAST")
    public Client client;

    @Param public Workload workload;

    @Param("1000000")
    public int numDocs;

    private CoreContainer container;
    private SolrCore core;
    private SolrQueryRequest request;
    private ExportVariantWriter writer;
    private long expectedBytes;
    private long expectedChecksum;
    private long firstWriteNanos;

    @Setup(Level.Trial)
    public void openCore() throws Exception {
      Path workDir = Path.of(EnvUtils.getProperty("workBaseDir", "build/work")).toAbsolutePath();
      if (numDocs <= 0) throw new IllegalArgumentException("numDocs must be positive");
      Path home = workDir.resolve("export-" + numDocs);
      Path complete = home.resolve("index-complete");
      boolean build = !Files.exists(complete);
      if (build && Files.exists(home)) {
        throw new IOException(
            "Refusing to overwrite an incomplete or unrelated directory: " + home);
      }
      Files.createDirectories(home);

      System.setProperty("solr.index.updatelog.enabled", "false");
      container =
          new CoreContainer(
              new NodeConfig.NodeConfigBuilder("export", home)
                  .setConfigSetBaseDirectory(
                      SolrBenchState.getFile("src/resources/configs").toAbsolutePath().toString())
                  .build());
      container.assertPathAllowed(home);
      container.load();
      if (build) {
        container.create(CORE, Map.of("configSet", "cloud-minimal"));
        index();
        Files.createFile(complete);
      }
      core = container.getCore(CORE);
      core.withSearcher(
          searcher -> {
            if (searcher.numDocs() != numDocs) {
              throw new IllegalStateException("Expected " + numDocs + " docs in " + home);
            }
            log("exporting from " + searcher.getTopReaderContext().leaves().size() + " segments");
            return null;
          });
      if (workload != null) {
        reference();
      }
    }

    /** Establish the expected production response outside the timed operation. */
    void reference() throws Exception {
      prepareExport(Variant.PRODUCTION);
      try {
        CountingOutputStream reference = write(OutputStream.nullOutputStream());
        expectedBytes = reference.count;
        expectedChecksum = reference.checksum.getValue();
        if (expectedBytes == 0) throw new IOException("Empty reference export");
      } finally {
        finishExport();
      }
    }

    // Not parallel, so that the documents are always the same and in the same order
    @SuppressWarnings("resource") // closing the client would close the container
    private void index() throws Exception {
      log("indexing " + numDocs + " docs ...");
      Docs docs =
          docs(DATA_SEED)
              .field("id", integers().incrementing())
              .field("uid_s_dv", strings().alpha().ofLengthBetween(8, 10))
              .field("seq_i_dv", integers().incrementing())
              .field("rnd_l_dv", longs().all())
              .field("low_s_dv", strings().alpha().maxCardinality(1000).ofLengthBetween(6, 8))
              .field("high_s_dv", strings().alpha().ofLengthBetween(12, 14))
              .field("f1_l_dv", longs().between(0, 1L << 40))
              .field("f2_l_dv", longs().between(0, 100_000))
              .field("f3_d_dv", doubles().fromZeroToOne())
              .field(
                  "f4_dt_dv",
                  dates().withMillisecondsBetween(1_600_000_000_000L, 1_700_000_000_000L))
              .field("f5_s_dv", strings().alpha().ofLengthBetween(20, 22))
              .field("f6_s_dv", strings().alpha().maxCardinality(5000).ofLengthBetween(8, 10));
      EmbeddedSolrServer client = new EmbeddedSolrServer(container, CORE);
      List<SolrInputDocument> batch = new ArrayList<>();
      for (int i = 1; i <= numDocs; i++) {
        batch.add(docs.inputDocument());
        if (batch.size() == 1000 || i == numDocs) {
          client.add(batch);
          batch.clear();
        }
      }
      client.commit();
    }

    /** Runs the query, which is not part of the measurement. */
    @Setup(Level.Invocation)
    public void prepareExport() throws Exception {
      prepareExport(variant);
    }

    private void prepareExport(Variant selected) throws Exception {
      ModifiableSolrParams params = new ModifiableSolrParams();
      params.set(CommonParams.Q, "*:*");
      params.set(CommonParams.SORT, workload.sort);
      params.set(CommonParams.FL, workload.fl);
      params.set(CommonParams.WT, CommonParams.JAVABIN);
      request = new SolrQueryRequestBase(core, params);
      try {
        SolrQueryResponse response = new SolrQueryResponse();
        SolrRequestInfo.setRequestInfo(new SolrRequestInfo(request, response));
        core.execute(core.getRequestHandler("/export"), request, response);
        if (response.getException() != null) {
          throw response.getException();
        }
        ExportWriter prepared = (ExportWriter) response.getValues().get("filestream");
        writer = new ExportVariantWriter(prepared, CommonParams.JAVABIN, selected);
      } catch (Throwable t) {
        // JMH and reference() only call finishExport() after a successful preparation.
        finishExport();
        throw t;
      }
    }

    @TearDown(Level.Invocation)
    public void finishExport() {
      if (firstWriteNanos > 0) {
        log("firstWriteNanos=" + firstWriteNanos);
        firstWriteNanos = 0;
      }
      SolrRequestInfo.clearRequestInfo();
      request.close();
    }

    @TearDown(Level.Trial)
    public void closeCore() {
      if (core != null) {
        core.close();
      }
      if (container != null) container.shutdown();
    }

    /** Writes the prepared export and returns the number of bytes. */
    public long export(OutputStream out) throws IOException {
      CountingOutputStream counting = write(out);
      if (counting.count != expectedBytes || counting.checksum.getValue() != expectedChecksum) {
        throw new IOException("Output differs from production for " + workload + " " + variant);
      }
      firstWriteNanos = counting.firstWriteNanos;
      return counting.count;
    }

    private CountingOutputStream write(OutputStream out) throws IOException {
      CountingOutputStream counting = new CountingOutputStream(out);
      try (ExportVariantWriter w = writer) {
        w.write(counting);
      }
      return counting;
    }
  }

  /** Validate serialized bytes and time the first write to the client. */
  private static final class CountingOutputStream extends OutputStream {
    private final OutputStream delegate;
    private final CRC32C checksum = new CRC32C();
    private final long start = System.nanoTime();
    private long firstWriteNanos;
    private long count;

    CountingOutputStream(OutputStream delegate) {
      this.delegate = delegate;
    }

    @Override
    public void write(int b) throws IOException {
      if (count == 0) firstWriteNanos = System.nanoTime() - start;
      checksum.update(b);
      count++;
      delegate.write(b);
    }

    @Override
    public void write(byte[] b, int off, int len) throws IOException {
      if (count == 0 && len > 0) firstWriteNanos = System.nanoTime() - start;
      checksum.update(b, off, len);
      count += len;
      delegate.write(b, off, len);
    }
  }

  /** Pace output against a cumulative byte budget, or pause to sample live heap separately. */
  private static final class DiagnosticClient extends OutputStream {
    private final Client mode;
    private final long length;
    private final long start = System.nanoTime();
    private long bytes;
    private int quarter = 1;

    DiagnosticClient(Client mode, long length) {
      this.mode = mode;
      this.length = length;
    }

    @Override
    public void write(int b) throws IOException {
      accept(1);
    }

    @Override
    public void write(byte[] b, int off, int len) throws IOException {
      accept(len);
    }

    private void accept(int len) throws IOException {
      bytes += len;
      if (mode == Client.RATE_20_MB) {
        waitUntil(start + bytes * 50);
      } else if (quarter <= 3 && bytes >= length * quarter / 4) {
        // Give the producer time to fill all available buffers while the client is stalled.
        waitUntil(System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(500));
        MemoryMXBean memory = ManagementFactory.getMemoryMXBean();
        memory.gc();
        log("quarter=" + quarter++ + " liveBytes=" + memory.getHeapMemoryUsage().getUsed());
      }
    }

    private static void waitUntil(long deadline) throws IOException {
      long remaining;
      while ((remaining = deadline - System.nanoTime()) > 0) {
        if (Thread.currentThread().isInterrupted()) throw new IOException("Client interrupted");
        LockSupport.parkNanos(remaining);
      }
    }
  }

  @Benchmark
  public long export(BenchState state) throws IOException {
    return state.export(
        state.client == Client.FAST
            ? OutputStream.nullOutputStream()
            : new DiagnosticClient(state.client, state.expectedBytes));
  }
}
