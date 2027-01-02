/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.solr.jersey;

import static org.apache.solr.client.solrj.response.JavaBinResponseParser.JAVABIN_CONTENT_TYPE_V2;
import static org.apache.solr.jersey.RequestContextKeys.SOLR_PARAMS;
import static org.apache.solr.jersey.RequestContextKeys.SOLR_QUERY_REQUEST;
import static org.apache.solr.jersey.RequestContextKeys.SOLR_QUERY_RESPONSE;
import static org.apache.solr.response.QueryResponseWriter.CONTENT_TYPE_TEXT_UTF8;

import jakarta.ws.rs.Produces;
import jakarta.ws.rs.WebApplicationException;
import jakarta.ws.rs.container.ContainerRequestContext;
import jakarta.ws.rs.container.ResourceContext;
import jakarta.ws.rs.core.Context;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.MultivaluedMap;
import jakarta.ws.rs.ext.MessageBodyWriter;
import java.io.IOException;
import java.io.OutputStream;
import java.lang.annotation.Annotation;
import java.lang.reflect.Type;
import org.apache.solr.common.params.SolrParams;
import org.apache.solr.handler.api.V2ApiUtils;
import org.apache.solr.request.SolrQueryRequest;
import org.apache.solr.request.SolrQueryRequestBase;
import org.apache.solr.response.CSVResponseWriter;
import org.apache.solr.response.JavaBinResponseWriter;
import org.apache.solr.response.PrometheusResponseWriter;
import org.apache.solr.response.QueryResponseWriter;
import org.apache.solr.response.RawResponseWriter;
import org.apache.solr.response.SolrQueryResponse;
import org.apache.solr.response.XMLResponseWriter;
import org.glassfish.jersey.jackson.internal.jackson.jaxrs.json.JacksonJsonProvider;

/**
 * A collection of thin Jersey shims around Solr's existing {@link QueryResponseWriter} interface
 */
public class MessageBodyWriters {

  /**
   * Writes JSON responses. It reads no request bodies, which leaves those to {@link
   * MessageBodyReaders.CachingJsonMessageBodyReader}: unlike this one, that reader rejects unknown
   * properties.
   */
  public static class JsonMessageBodyWriter extends JacksonJsonProvider {
    @Override
    public boolean isReadable(
        Class<?> type, Type genericType, Annotation[] annotations, MediaType mediaType) {
      return false;
    }
  }

  // Jersey has a default MessageBodyWriter for JSON so we don't need to declare one here
  // Which other response-writer formats are worth carrying forward into v2?

  @Produces(MediaType.APPLICATION_XML)
  public static class XmlMessageBodyWriter extends BaseMessageBodyWriter
      implements MessageBodyWriter<Object> {
    @Override
    public QueryResponseWriter createResponseWriter() {
      return new XMLResponseWriter();
    }

    @Override
    public String getSupportedMediaType() {
      return MediaType.APPLICATION_XML;
    }
  }

  @Produces(JAVABIN_CONTENT_TYPE_V2)
  public static class JavabinMessageBodyWriter extends BaseMessageBodyWriter
      implements MessageBodyWriter<Object> {
    @Override
    public QueryResponseWriter createResponseWriter() {
      return new JavaBinResponseWriter();
    }

    @Override
    public String getSupportedMediaType() {
      return JAVABIN_CONTENT_TYPE_V2;
    }
  }

  @Produces(RawResponseWriter.CONTENT_TYPE)
  public static class RawMessageBodyWriter extends BaseMessageBodyWriter
      implements MessageBodyWriter<Object> {
    @Override
    public QueryResponseWriter createResponseWriter() {
      return new RawResponseWriter();
    }

    @Override
    public String getSupportedMediaType() {
      return RawResponseWriter.CONTENT_TYPE;
    }
  }

  @Produces(CONTENT_TYPE_TEXT_UTF8)
  public static class CsvMessageBodyWriter extends BaseMessageBodyWriter
      implements MessageBodyWriter<Object> {
    @Override
    public QueryResponseWriter createResponseWriter() {
      return new CSVResponseWriter();
    }

    @Override
    public String getSupportedMediaType() {
      return CONTENT_TYPE_TEXT_UTF8;
    }
  }

  @Produces(PrometheusResponseWriter.CONTENT_TYPE_PROMETHEUS)
  public static class PrometheusMessageBodyWriter extends BaseMessageBodyWriter
      implements MessageBodyWriter<Object> {
    @Override
    public QueryResponseWriter createResponseWriter() {
      return new PrometheusResponseWriter();
    }

    @Override
    public String getSupportedMediaType() {
      return PrometheusResponseWriter.CONTENT_TYPE_PROMETHEUS;
    }
  }

  @Produces(PrometheusResponseWriter.CONTENT_TYPE_OPEN_METRICS)
  public static class OpenmetricsMessageBodyWriter extends BaseMessageBodyWriter
      implements MessageBodyWriter<Object> {
    @Override
    public QueryResponseWriter createResponseWriter() {
      // same writer handles both Prometheus and OpenMetrics
      return new PrometheusResponseWriter();
    }

    @Override
    public String getSupportedMediaType() {
      return PrometheusResponseWriter.CONTENT_TYPE_OPEN_METRICS;
    }
  }

  public abstract static class BaseMessageBodyWriter implements MessageBodyWriter<Object> {

    @Context protected ResourceContext resourceContext;
    private final QueryResponseWriter responseWriter = createResponseWriter();

    public abstract QueryResponseWriter createResponseWriter();

    public abstract String getSupportedMediaType();

    @Override
    public boolean isWriteable(
        Class<?> type, Type genericType, Annotation[] annotations, MediaType mediaType) {
      return mediaType.equals(MediaType.valueOf(getSupportedMediaType()));
    }

    @Override
    public void writeTo(
        Object toWrite,
        Class<?> type,
        Type genericType,
        Annotation[] annotations,
        MediaType mediaType,
        MultivaluedMap<String, Object> httpHeaders,
        OutputStream entityStream)
        throws IOException, WebApplicationException {
      final ContainerRequestContext requestContext =
          resourceContext.getResource(ContainerRequestContext.class);
      final SolrQueryRequest existingRequest =
          (SolrQueryRequest) requestContext.getProperty(SOLR_QUERY_REQUEST);
      // Collection-scoped requests served by a non-hosting node have no SolrQueryRequest
      final SolrQueryRequest solrQueryRequest =
          existingRequest != null
              ? existingRequest
              : new SolrQueryRequestBase(
                  null, (SolrParams) requestContext.getProperty(SOLR_PARAMS));
      final SolrQueryResponse solrQueryResponse =
          (SolrQueryResponse) requestContext.getProperty(SOLR_QUERY_RESPONSE);

      V2ApiUtils.squashIntoSolrResponseWithHeader(solrQueryResponse, toWrite);
      responseWriter.write(entityStream, solrQueryRequest, solrQueryResponse, mediaType.toString());
    }
  }
}
