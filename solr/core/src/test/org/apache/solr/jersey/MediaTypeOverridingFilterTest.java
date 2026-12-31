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

package org.apache.solr.jersey;

import static jakarta.ws.rs.core.HttpHeaders.ACCEPT;
import static jakarta.ws.rs.core.HttpHeaders.CONTENT_TYPE;
import static jakarta.ws.rs.core.MediaType.APPLICATION_JSON;
import static jakarta.ws.rs.core.MediaType.APPLICATION_XML;
import static org.apache.solr.SolrTestCaseJ4.assumeWorkingMockito;
import static org.apache.solr.SolrTestCaseJ4.params;
import static org.apache.solr.common.params.CommonParams.WT;
import static org.apache.solr.jersey.RequestContextKeys.SOLR_PARAMS;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import jakarta.ws.rs.container.ContainerRequestContext;
import jakarta.ws.rs.container.ContainerResponseContext;
import jakarta.ws.rs.container.ResourceInfo;
import jakarta.ws.rs.core.MultivaluedHashMap;
import jakarta.ws.rs.core.MultivaluedMap;
import org.apache.solr.SolrTestCase;
import org.apache.solr.handler.admin.api.ReloadCollectionAPI;
import org.apache.solr.response.RawResponseWriter;
import org.glassfish.jersey.process.Inflector;
import org.glassfish.jersey.server.ExtendedUriInfo;
import org.glassfish.jersey.server.model.Resource;
import org.glassfish.jersey.server.model.ResourceMethod;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

/** Checks v2 response-format negotiation: 'Accept' is honored and 'wt' is ignored. */
public class MediaTypeOverridingFilterTest extends SolrTestCase {

  @Mock private ResourceInfo resourceInfo;
  @InjectMocks private MediaTypeOverridingFilter filter;

  private AutoCloseable mocks;
  private ContainerRequestContext request;
  private ContainerResponseContext response;
  private MultivaluedMap<String, String> requestHeaders;
  private MultivaluedMap<String, Object> responseHeaders;

  @BeforeClass
  public static void ensureWorkingMockito() {
    assumeWorkingMockito();
  }

  @Before
  public void setUpFilter() {
    mocks = MockitoAnnotations.openMocks(this);
    request = mock(ContainerRequestContext.class);
    response = mock(ContainerResponseContext.class);
    requestHeaders = new MultivaluedHashMap<>();
    responseHeaders = new MultivaluedHashMap<>();
    responseHeaders.putSingle(CONTENT_TYPE, APPLICATION_XML);
    doReturn(ReloadCollectionAPI.class).when(resourceInfo).getResourceClass();
    when(request.getHeaders()).thenReturn(requestHeaders);
    when(request.getHeaderString(ACCEPT)).thenAnswer(ignored -> requestHeaders.getFirst(ACCEPT));
    when(response.getHeaders()).thenReturn(responseHeaders);
    when(response.getStatus()).thenReturn(200);
  }

  @After
  public void closeMocks() throws Exception {
    mocks.close();
  }

  @Test
  public void testWtDoesNotOverrideAcceptHeader() throws Exception {
    requestHeaders.putSingle(ACCEPT, APPLICATION_XML);
    for (String wt : new String[] {"json", "javabin"}) {
      when(request.getProperty(SOLR_PARAMS)).thenReturn(params(WT, wt));

      filter.filter(request, response);

      assertEquals(wt, APPLICATION_XML, responseHeaders.getFirst(CONTENT_TYPE));
    }
  }

  @Test
  public void testWtWithoutAcceptStillDefaultsToJson() throws Exception {
    for (String wt : new String[] {"xml", "javabin"}) {
      responseHeaders.putSingle(CONTENT_TYPE, APPLICATION_XML);
      when(request.getProperty(SOLR_PARAMS)).thenReturn(params(WT, wt));

      filter.filter(request, response);

      assertEquals(wt, APPLICATION_JSON, responseHeaders.getFirst(CONTENT_TYPE));
    }
  }

  @Test
  public void testAcceptHeaderUsedWithoutWt() throws Exception {
    when(request.getProperty(SOLR_PARAMS)).thenReturn(params());
    requestHeaders.putSingle(ACCEPT, APPLICATION_XML);

    filter.filter(request, response);

    assertEquals(APPLICATION_XML, responseHeaders.getFirst(CONTENT_TYPE));
  }

  @Test
  public void testDefaultsToJsonWithoutWt() throws Exception {
    when(request.getProperty(SOLR_PARAMS)).thenReturn(params());
    for (String accept : new String[] {null, "*/*"}) {
      requestHeaders.clear();
      if (accept != null) {
        requestHeaders.putSingle(ACCEPT, accept);
      }
      responseHeaders.putSingle(CONTENT_TYPE, APPLICATION_XML);

      filter.filter(request, response);

      assertEquals(APPLICATION_JSON, responseHeaders.getFirst(CONTENT_TYPE));
    }
  }

  @Test
  public void testMissingParamsStillDefaultsToJson() throws Exception {
    filter.filter(request, response);

    assertEquals(APPLICATION_JSON, responseHeaders.getFirst(CONTENT_TYPE));
  }

  @Test
  public void testErrorsPreserveMediaType() throws Exception {
    when(request.getProperty(SOLR_PARAMS)).thenReturn(params(WT, "javabin"));
    for (int status : new int[] {400, 500}) {
      when(response.getStatus()).thenReturn(status);

      filter.filter(request, response);

      assertEquals(APPLICATION_XML, responseHeaders.getFirst(CONTENT_TYPE));
    }
  }

  @Test
  public void testUnmatchedResourcePreservesMediaType() throws Exception {
    doReturn(null).when(resourceInfo).getResourceClass();

    filter.filter(request, response);

    assertEquals(APPLICATION_XML, responseHeaders.getFirst(CONTENT_TYPE));
  }

  @Test
  public void testDeclaredProducesPreservesNegotiatedType() throws Exception {
    final Resource.Builder resource = Resource.builder("/raw");
    resource
        .addMethod("GET")
        .produces(RawResponseWriter.CONTENT_TYPE)
        .handledBy((Inflector<ContainerRequestContext, String>) ctx -> "");
    final ResourceMethod method = resource.build().getResourceMethods().get(0);
    final ExtendedUriInfo uriInfo = mock(ExtendedUriInfo.class);
    when(uriInfo.getMatchedResourceMethod()).thenReturn(method);
    when(request.getUriInfo()).thenReturn(uriInfo);
    responseHeaders.putSingle(CONTENT_TYPE, RawResponseWriter.CONTENT_TYPE);

    filter.filter(request, response);

    assertEquals(RawResponseWriter.CONTENT_TYPE, responseHeaders.getFirst(CONTENT_TYPE));
  }

  @Test
  public void testBlankAndUnknownWtDoNotOverrideNegotiatedType() throws Exception {
    requestHeaders.putSingle(ACCEPT, APPLICATION_XML);
    for (String wt : new String[] {"", "unknown"}) {
      when(request.getProperty(SOLR_PARAMS)).thenReturn(params(WT, wt));

      filter.filter(request, response);

      assertEquals(APPLICATION_XML, responseHeaders.getFirst(CONTENT_TYPE));
    }
  }
}
