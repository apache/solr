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
package org.apache.solr.schema;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.apache.lucene.util.Version;
import org.apache.solr.SolrTestCase;
import org.apache.solr.core.SolrResourceLoader;
import org.apache.solr.util.ExternalPaths;
import org.junit.Test;

/**
 * Checks that the configsets shipped with Solr describe every field, dynamic field and field type
 * of their schema, so that an element added later doesn't go without a description.
 */
public class TestDefaultConfigSetMetadata extends SolrTestCase {

  private static final String DESCRIPTION = "dc:description";

  @Test
  public void testDefaultConfigSetIsDescribed() throws IOException {
    assertSchemaIsDescribed(ExternalPaths.DEFAULT_CONFIGSET);
  }

  @Test
  public void testMultilingualConfigSetIsDescribed() throws IOException {
    assertSchemaIsDescribed(
        ExternalPaths.SERVER_HOME.resolve("configsets").resolve("_multilingual").resolve("conf"));
  }

  private static void assertSchemaIsDescribed(Path confDir) throws IOException {
    SolrResourceLoader loader = new SolrResourceLoader(confDir);
    IndexSchema schema;
    try (InputStream in = Files.newInputStream(confDir.resolve("managed-schema.xml"))) {
      schema =
          new IndexSchema(
              "managed-schema.xml",
              () -> IndexSchemaFactory.getParsedSchema(in, loader, "managed-schema.xml"),
              Version.LATEST,
              loader,
              null);
    }

    List<String> undescribed = new ArrayList<>();
    check(undescribed, "schema", schema.getSchemaName(), schema.getMetadata());
    for (SchemaField field : schema.getFields().values()) {
      check(undescribed, "field", field.getName(), field.getMetadata());
    }
    for (SchemaField field : schema.getDynamicFieldPrototypes()) {
      check(undescribed, "dynamic field", field.getName(), field.getMetadata());
    }
    for (FieldType type : schema.getFieldTypes().values()) {
      check(undescribed, "field type", type.getTypeName(), type.getMetadata());
    }
    assertTrue(
        confDir + " has elements without a non-empty " + DESCRIPTION + ": " + undescribed,
        undescribed.isEmpty());
  }

  private static void check(
      List<String> undescribed, String kind, String name, SchemaMetadata metadata) {
    if (!(metadata.get(DESCRIPTION) instanceof String description) || description.isBlank()) {
      undescribed.add(kind + " " + name);
    }
  }
}
