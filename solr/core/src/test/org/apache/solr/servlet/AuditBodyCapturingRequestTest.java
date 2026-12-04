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

import static org.apache.solr.SolrTestCaseJ4.assumeWorkingMockito;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import jakarta.servlet.ReadListener;
import jakarta.servlet.ServletInputStream;
import jakarta.servlet.http.HttpServletRequest;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import org.apache.solr.SolrTestCase;
import org.junit.BeforeClass;
import org.junit.Test;

public class AuditBodyCapturingRequestTest extends SolrTestCase {

  @BeforeClass
  public static void ensureAssumptions() {
    assumeWorkingMockito();
  }

  @Test
  public void capturesWhatIsRead() throws IOException {
    AuditBodyCapturingRequest req = request("{\"name\":\"blå\"}");
    req.enableCapture();
    assertNull(req.getCapturedBody());
    assertEquals("{\"name\":\"blå\"}", read(req));
    assertEquals("{\"name\":\"blå\"}", req.getCapturedBody());
  }

  @Test
  public void capturesNothingUnlessEnabled() throws IOException {
    AuditBodyCapturingRequest req = request("{}");
    assertEquals("{}", read(req));
    req.enableCapture();
    assertNull(req.getCapturedBody());
  }

  @Test
  public void truncatesLargeBody() throws IOException {
    String body = "x".repeat(AuditBodyCapturingRequest.MAX_BYTES + 100);
    AuditBodyCapturingRequest req = request(body);
    req.enableCapture();
    assertEquals(body, read(req));
    assertEquals(
        "x".repeat(AuditBodyCapturingRequest.MAX_BYTES)
            + AuditBodyCapturingRequest.TRUNCATED_SUFFIX,
        req.getCapturedBody());
  }

  @Test
  public void loggableContentTypes() {
    assertTrue(HttpSolrCall.isLoggableContentType("application/json; charset=UTF-8"));
    assertTrue(HttpSolrCall.isLoggableContentType("text/xml"));
    assertFalse(HttpSolrCall.isLoggableContentType("application/octet-stream"));
    assertFalse(HttpSolrCall.isLoggableContentType("application/x-www-form-urlencoded"));
    assertFalse(HttpSolrCall.isLoggableContentType(null));
  }

  @Test
  public void credentialsPaths() {
    assertTrue(HttpSolrCall.isCredentialsPath("/admin/authentication"));
    assertTrue(HttpSolrCall.isCredentialsPath("/cluster/security/authentication"));
    assertFalse(HttpSolrCall.isCredentialsPath("/admin/authorization"));
    assertFalse(HttpSolrCall.isCredentialsPath("/cluster/security/authorization"));
    assertFalse(HttpSolrCall.isCredentialsPath("/admin/collections"));
  }

  @Test
  public void redactsValuesButKeepsKeys() {
    assertEquals(
        "{\"set-user\":{\"tom\":\"--REDACTED--\"},\"set-property\":{\"a\":[\"--REDACTED--\"]}}",
        AuditBodyCapturingRequest.redact(
            "{\"set-user\": {\"tom\": \"secret\"}, \"set-property\": {\"a\": [true]}}"));
    assertEquals(
        AuditBodyCapturingRequest.REDACTED,
        AuditBodyCapturingRequest.redact("{\"set-user\": {\"tom\": \"sec"));
    assertNull(AuditBodyCapturingRequest.redact(null));
  }

  private static String read(HttpServletRequest req) throws IOException {
    return new String(req.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
  }

  private static AuditBodyCapturingRequest request(String body) throws IOException {
    ByteArrayInputStream in = new ByteArrayInputStream(body.getBytes(StandardCharsets.UTF_8));
    HttpServletRequest req = mock(HttpServletRequest.class);
    when(req.getInputStream())
        .thenReturn(
            new ServletInputStream() {
              @Override
              public int read() {
                return in.read();
              }

              @Override
              public boolean isFinished() {
                return in.available() == 0;
              }

              @Override
              public boolean isReady() {
                return true;
              }

              @Override
              public void setReadListener(ReadListener readListener) {}
            });
    return new AuditBodyCapturingRequest(req);
  }
}
