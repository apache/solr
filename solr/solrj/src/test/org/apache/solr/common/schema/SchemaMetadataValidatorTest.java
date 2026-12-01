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
package org.apache.solr.common.schema;

import java.util.List;
import java.util.Map;
import org.apache.solr.SolrTestCase;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.schema.SchemaMetadataValidator.Limits;
import org.junit.Test;

public class SchemaMetadataValidatorTest extends SolrTestCase {

  @Test
  public void testVocabulary() {
    assertEquals(55, SchemaMetadataVocabulary.DCMI_TERMS.size());
    assertTrue(SchemaMetadataVocabulary.isDcmiTerm("accessRights"));
    assertFalse(SchemaMetadataVocabulary.isDcmiTerm("accessrights"));
    assertEquals("dc:description", SchemaMetadataVocabulary.qualifiedKey("description"));
    assertEquals("dc:description", SchemaMetadataVocabulary.qualifiedKey("dc:description"));
    assertEquals("ext:description", SchemaMetadataVocabulary.qualifiedKey("ext:description"));
    assertEquals("foo", SchemaMetadataVocabulary.qualifiedKey("foo"));
    assertEquals("ext", SchemaMetadataVocabulary.prefix("ext:unit"));
    assertNull(SchemaMetadataVocabulary.prefix("title"));
  }

  @Test
  public void testCustomLimits() {
    Limits limits = new Limits(8, 3, 2, 1, 100);
    SchemaMetadataValidator.validate(Map.of("ext:a", "abc"), "test", limits);
    assertRejected(Map.of("ext:abcdef", "v"), limits, "longer than 8 characters");
    assertRejected(Map.of("ext:a", "abcd"), limits, "longer than 3 characters");
    assertRejected(Map.of("ext:a", 1, "ext:b", 2, "ext:c", 3), limits, "more than 2 entries");
    assertRejected(Map.of("ext:a", List.of(List.of(1))), limits, "nested deeper than 1 levels");
  }

  @Test
  public void testDefaults() {
    assertEquals(new Limits(64, 1024, 64, 3, 256 * 1024), Limits.DEFAULTS);
    assertEquals(Limits.DEFAULTS, Limits.fromSystemProperties());
  }

  @Test
  public void testTotalSize() {
    assertEquals(0, SchemaMetadataValidator.size(Map.of()));
    assertEquals("{\"title\":\"x\"}".length(), SchemaMetadataValidator.size(Map.of("title", "x")));
    Limits limits = new Limits(64, 1024, 64, 3, 10);
    SchemaMetadataValidator.validateTotalSize(10, "schema 's'", limits);
    SolrException e =
        expectThrows(
            SolrException.class,
            () -> SchemaMetadataValidator.validateTotalSize(11, "schema 's'", limits));
    assertEquals(SolrException.ErrorCode.BAD_REQUEST.code, e.code());
    assertTrue(
        e.getMessage(),
        e.getMessage()
            .contains(
                "system property solr.schema.meta.total.size.max"
                    + " (environment variable SOLR_SCHEMA_META_TOTAL_SIZE_MAX)"));
  }

  private static void assertRejected(Map<String, ?> meta, Limits limits, String expected) {
    SolrException e =
        expectThrows(
            SolrException.class, () -> SchemaMetadataValidator.validate(meta, "test", limits));
    assertEquals(SolrException.ErrorCode.BAD_REQUEST.code, e.code());
    assertTrue(e.getMessage(), e.getMessage().contains(expected));
  }
}
