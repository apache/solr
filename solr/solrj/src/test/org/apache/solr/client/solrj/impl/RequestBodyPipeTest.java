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

package org.apache.solr.client.solrj.impl;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.net.http.HttpTimeoutException;
import java.time.Duration;
import java.util.Random;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.lucene.tests.util.TestUtil;
import org.apache.solr.SolrTestCase;
import org.apache.solr.common.util.ExecutorUtil;
import org.apache.solr.common.util.SolrNamedThreadFactory;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

public class RequestBodyPipeTest extends SolrTestCase {

  private static final int MORE_THAN_FITS = 100_000;

  private final RequestBodyPipe pipe = new RequestBodyPipe(Duration.ofSeconds(60));
  private ExecutorService writers;

  @Before
  public void createWriters() {
    writers = ExecutorUtil.newMDCAwareCachedThreadPool(new SolrNamedThreadFactory("writer"));
  }

  @After
  public void stopWriters() {
    ExecutorUtil.shutdownNowAndAwaitTermination(writers);
  }

  private Future<?> write(byte[] body) {
    return writers.submit(
        () -> {
          pipe.sink().write(body);
          return null;
        });
  }

  @Test
  public void testRoundTrip() throws Exception {
    byte[] body = new byte[atLeast(MORE_THAN_FITS)];
    random().nextBytes(body);
    long seed = random().nextLong();
    writers.submit(
        () -> {
          var random = new Random(seed);
          for (int pos = 0; pos < body.length; ) {
            int len = Math.min(body.length - pos, TestUtil.nextInt(random, 1, 20_000));
            if (len == 1) {
              pipe.sink().write(body[pos]);
            } else {
              pipe.sink().write(body, pos, len);
            }
            pos += len;
          }
          pipe.complete();
          return null;
        });
    var received = new ByteArrayOutputStream();
    byte[] chunk = new byte[20_000];
    while (true) {
      if (rarely()) {
        int b = pipe.source().read();
        if (b == -1) {
          break;
        }
        received.write(b);
      } else {
        int off = random().nextInt(100);
        int n = pipe.source().read(chunk, off, TestUtil.nextInt(random(), 1, 19_000));
        if (n == -1) {
          break;
        }
        received.write(chunk, off, n);
      }
    }
    assertArrayEquals(body, received.toByteArray());
    assertEquals("still at the end", -1, pipe.source().read());
  }

  /** As with an executor that starts a thread per task: {@code PipedInputStream} fails here. */
  @Test
  public void testWriterOutlivesThreadThatReadLast() throws Exception {
    Future<?> writing = write(new byte[MORE_THAN_FITS]);
    Thread reader =
        new Thread(
            () -> {
              try {
                pipe.source().read();
              } catch (IOException e) {
                throw new RuntimeException(e);
              }
            });
    reader.start();
    reader.join();
    // Longer than the 1 s after which PipedInputStream looks at the thread.
    expectThrows(TimeoutException.class, () -> writing.get(1500, TimeUnit.MILLISECONDS));
    assertEquals(MORE_THAN_FITS - 1, pipe.source().readNBytes(MORE_THAN_FITS - 1).length);
    writing.get(30, TimeUnit.SECONDS);
  }

  @Test
  public void testFailureIsNotTheEnd() throws Exception {
    var failure = new IllegalStateException();
    pipe.sink().write(1);
    pipe.sink().close();
    pipe.fail(failure);
    IOException e = expectThrows(IOException.class, () -> pipe.source().readAllBytes());
    assertSame(failure, e.getCause());
  }

  @Test
  public void testClosingSourceReleasesWriter() throws Exception {
    Future<?> writing = write(new byte[MORE_THAN_FITS]);
    pipe.source().close();
    Exception e = expectThrows(Exception.class, () -> writing.get(30, TimeUnit.SECONDS));
    assertTrue(e.toString(), e.getCause() instanceof IOException);
  }

  @Test
  public void testNeitherEndWaitsPastDeadline() {
    var expired = new RequestBodyPipe(Duration.ofMillis(1));
    expectThrows(HttpTimeoutException.class, () -> expired.source().read());
    expectThrows(HttpTimeoutException.class, () -> expired.sink().write(new byte[MORE_THAN_FITS]));
  }

  @Test
  public void testHugeTimeout() throws Exception {
    var patient = new RequestBodyPipe(Duration.ofSeconds(Long.MAX_VALUE));
    writers.submit(
        () -> {
          patient.sink().write(1);
          return null;
        });
    assertEquals(1, patient.source().read());
  }

  @Test
  public void testInterruptedWriterFails() {
    Thread.currentThread().interrupt();
    expectThrows(InterruptedIOException.class, () -> pipe.sink().write(new byte[MORE_THAN_FITS]));
    assertTrue(Thread.interrupted());
  }
}
