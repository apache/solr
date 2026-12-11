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
package org.apache.solr.servlet;

import jakarta.servlet.ServletInputStream;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletRequestWrapper;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.solr.common.util.Utils;

/**
 * Keeps a size-capped copy of the request body as the handler reads it, for the audit log. Nothing
 * is copied until {@link #enableCapture()} is called.
 */
class AuditBodyCapturingRequest extends HttpServletRequestWrapper {
  static final int MAX_BYTES = 8192;
  static final String TRUNCATED_SUFFIX = "...[truncated]";
  static final String REDACTED = "--REDACTED--";

  private ByteArrayOutputStream captured;
  private boolean readStarted;
  private boolean truncated;

  AuditBodyCapturingRequest(HttpServletRequest request) {
    super(request);
  }

  /** Starts capturing. Has no effect if part of the body was already read. */
  void enableCapture() {
    if (!readStarted && captured == null) {
      captured = new ByteArrayOutputStream();
    }
  }

  /** The part of the body read so far, or null if nothing was captured. */
  String getCapturedBody() {
    if (captured == null || captured.size() == 0) {
      return null;
    }
    String body = captured.toString(charset());
    return truncated ? body + TRUNCATED_SUFFIX : body;
  }

  /**
   * Returns the JSON body with every value replaced by {@link #REDACTED}, keeping the structure and
   * keys. A body that is not valid JSON, e.g. because it was truncated, is redacted as a whole.
   */
  static String redact(String body) {
    if (body == null) {
      return null;
    }
    try {
      return Utils.toJSONString(redactValues(Utils.fromJSONString(body)), -1);
    } catch (RuntimeException e) {
      return REDACTED;
    }
  }

  private static Object redactValues(Object json) {
    if (json instanceof Map<?, ?> map) {
      Map<Object, Object> redacted = new LinkedHashMap<>();
      map.forEach((k, v) -> redacted.put(k, redactValues(v)));
      return redacted;
    }
    if (json instanceof List<?> list) {
      return list.stream().map(AuditBodyCapturingRequest::redactValues).toList();
    }
    return REDACTED;
  }

  private Charset charset() {
    try {
      String encoding = getCharacterEncoding();
      return encoding == null ? StandardCharsets.UTF_8 : Charset.forName(encoding);
    } catch (IllegalArgumentException e) {
      return StandardCharsets.UTF_8;
    }
  }

  private void capture(byte[] b, int off, int len) {
    if (captured == null) {
      readStarted = true;
      return;
    }
    int room = MAX_BYTES - captured.size();
    if (len > room) {
      truncated = true;
    }
    if (room > 0) {
      captured.write(b, off, Math.min(len, room));
    }
  }

  @Override
  public ServletInputStream getInputStream() throws IOException {
    return new ServletInputStreamWrapper(super.getInputStream()) {
      @Override
      public void close() {
        // Only the container closes the underlying stream, see ServletUtils#closeShield
        this.stream = ServletUtils.ClosedServletInputStream.CLOSED_SERVLET_INPUT_STREAM;
      }

      @Override
      public int read() throws IOException {
        int b = stream.read();
        if (b >= 0) {
          capture(new byte[] {(byte) b}, 0, 1);
        }
        return b;
      }

      @Override
      public int read(byte[] b) throws IOException {
        return read(b, 0, b.length);
      }

      @Override
      public int read(byte[] b, int off, int len) throws IOException {
        int n = stream.read(b, off, len);
        if (n > 0) {
          capture(b, off, n);
        }
        return n;
      }
    };
  }
}
