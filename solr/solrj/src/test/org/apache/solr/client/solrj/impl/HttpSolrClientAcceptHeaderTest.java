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

import static org.apache.solr.client.solrj.response.JavaBinResponseParser.JAVABIN_CONTENT_TYPE;
import static org.apache.solr.client.solrj.response.JavaBinResponseParser.JAVABIN_CONTENT_TYPE_V2;

import org.apache.solr.SolrTestCase;
import org.apache.solr.client.solrj.response.InputStreamResponseParser;
import org.apache.solr.client.solrj.response.JavaBinResponseParser;
import org.apache.solr.client.solrj.response.XMLResponseParser;
import org.junit.Test;

/** Tests the 'Accept' header SolrJ derives from a response parser. */
public class HttpSolrClientAcceptHeaderTest extends SolrTestCase {

  @Test
  public void testPreferredContentTypeIsListedFirst() {
    assertEquals(
        JAVABIN_CONTENT_TYPE_V2 + ", " + JAVABIN_CONTENT_TYPE,
        HttpSolrClient.acceptHeaderFor(new JavaBinResponseParser()));
  }

  @Test
  public void testSingleContentType() {
    assertEquals("application/xml", HttpSolrClient.acceptHeaderFor(new XMLResponseParser()));
  }

  @Test
  public void testNoHeaderWhenParserAcceptsAnything() {
    assertNull(HttpSolrClient.acceptHeaderFor(new InputStreamResponseParser("json")));
  }
}
