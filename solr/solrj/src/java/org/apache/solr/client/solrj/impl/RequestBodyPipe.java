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

import java.io.IOException;
import java.io.InputStream;
import java.io.InterruptedIOException;
import java.io.OutputStream;
import java.net.http.HttpTimeoutException;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * A bounded buffer that carries a request body from the task writing it to the HTTP client reading
 * it. It differs from {@link java.io.PipedInputStream} in what executors and HTTP need:
 *
 * <ul>
 *   <li>Either end may be used from many threads, each of which may end at any time.
 *   <li>The reader sees the end of the body only after {@link #complete()}. If writing it failed,
 *       reading fails too, so that a partial body can't pass for a whole one.
 *   <li>Neither end waits for the other beyond a deadline.
 * </ul>
 */
final class RequestBodyPipe {
  private static final int CAPACITY = 8192;

  private final ReentrantLock lock = new ReentrantLock();
  private final Condition changed = lock.newCondition();
  private final long deadlineNanos;

  // All guarded by lock.
  private final byte[] buffer = new byte[CAPACITY];
  private int start;
  private int size;
  private boolean completed;
  private Throwable failure;
  private boolean readerClosed;

  private final InputStream source = new Source();
  private final OutputStream sink = new Sink();

  /**
   * @param timeout how long from now either end may wait for the other
   */
  RequestBodyPipe(Duration timeout) {
    // Saturates, unlike Duration.toNanos().
    this.deadlineNanos = System.nanoTime() + TimeUnit.NANOSECONDS.convert(timeout);
  }

  /** The end to read the body from. Closing it makes further writes fail. */
  InputStream source() {
    return source;
  }

  /** The end to write the body to. Closing it has no effect; see {@link #complete()}. */
  OutputStream sink() {
    return sink;
  }

  /** The whole body has been written. */
  void complete() {
    lock.lock();
    try {
      completed = true;
      changed.signalAll();
    } finally {
      lock.unlock();
    }
  }

  /** The rest of the body can't be written. */
  void fail(Throwable cause) {
    lock.lock();
    try {
      failure = cause;
      changed.signalAll();
    } finally {
      lock.unlock();
    }
  }

  private void awaitData() throws IOException {
    while (size == 0 && !completed && failure == null && !readerClosed) {
      awaitChange();
    }
    if (readerClosed) {
      throw new IOException("Request body stream closed");
    }
    if (failure != null) {
      throw new IOException("Could not write the request body", failure);
    }
  }

  private void awaitSpace() throws IOException {
    while (size == CAPACITY && !readerClosed) {
      awaitChange();
    }
    if (readerClosed) {
      throw new IOException("Request ended before its body was written");
    }
  }

  private void awaitChange() throws IOException {
    long remaining = deadlineNanos - System.nanoTime();
    if (remaining <= 0) {
      throw new HttpTimeoutException("Timed out transferring the request body");
    }
    try {
      changed.awaitNanos(remaining);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      var ioe = new InterruptedIOException("Interrupted transferring the request body");
      ioe.initCause(e);
      throw ioe;
    }
  }

  private class Source extends InputStream {
    @Override
    public int read() throws IOException {
      byte[] one = new byte[1];
      return read(one, 0, 1) == -1 ? -1 : one[0] & 0xFF;
    }

    @Override
    public int read(byte[] b, int off, int len) throws IOException {
      Objects.checkFromIndexSize(off, len, b.length);
      if (len == 0) {
        return 0;
      }
      lock.lock();
      try {
        awaitData();
        if (size == 0) {
          return -1;
        }
        int total = Math.min(len, size);
        int untilWrap = Math.min(total, CAPACITY - start);
        System.arraycopy(buffer, start, b, off, untilWrap);
        System.arraycopy(buffer, 0, b, off + untilWrap, total - untilWrap);
        start = (start + total) % CAPACITY;
        size -= total;
        changed.signalAll();
        return total;
      } finally {
        lock.unlock();
      }
    }

    @Override
    public void close() {
      lock.lock();
      try {
        readerClosed = true;
        changed.signalAll();
      } finally {
        lock.unlock();
      }
    }
  }

  private class Sink extends OutputStream {
    @Override
    public void write(int b) throws IOException {
      write(new byte[] {(byte) b}, 0, 1);
    }

    @Override
    public void write(byte[] b, int off, int len) throws IOException {
      Objects.checkFromIndexSize(off, len, b.length);
      lock.lock();
      try {
        while (len > 0) {
          awaitSpace();
          int end = (start + size) % CAPACITY;
          int chunk = Math.min(len, Math.min(CAPACITY - size, CAPACITY - end));
          System.arraycopy(b, off, buffer, end, chunk);
          size += chunk;
          off += chunk;
          len -= chunk;
          changed.signalAll();
        }
      } finally {
        lock.unlock();
      }
    }
  }
}
