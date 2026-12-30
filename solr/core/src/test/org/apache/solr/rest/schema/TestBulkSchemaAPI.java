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
package org.apache.solr.rest.schema;

import static org.apache.solr.common.util.Utils.fromJSONString;
import static org.hamcrest.Matchers.containsString;

import java.lang.invoke.MethodHandles;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.Consumer;
import org.apache.commons.io.file.PathUtils;
import org.apache.lucene.misc.SweetSpotSimilarity;
import org.apache.lucene.search.similarities.BM25Similarity;
import org.apache.lucene.search.similarities.DFISimilarity;
import org.apache.lucene.search.similarities.PerFieldSimilarityWrapper;
import org.apache.lucene.search.similarities.Similarity;
import org.apache.solr.client.solrj.request.SolrQuery;
import org.apache.solr.client.solrj.request.schema.SchemaRequest;
import org.apache.solr.common.SolrDocumentList;
import org.apache.solr.core.CoreContainer;
import org.apache.solr.core.SolrCore;
import org.apache.solr.schema.AbstractSpatialPrefixTreeFieldType;
import org.apache.solr.schema.IndexSchema;
import org.apache.solr.schema.SimilarityFactory;
import org.apache.solr.search.similarities.SchemaSimilarityFactory;
import org.apache.solr.util.LogListener;
import org.apache.solr.util.RestTestBase;
import org.apache.solr.util.RestTestHarness;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class TestBulkSchemaAPI extends RestTestBase {
  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

  @Before
  public void before() throws Exception {
    Path tmpSolrHome = createTempDir();
    PathUtils.copyDirectory(TEST_HOME(), tmpSolrHome);

    System.setProperty("managed.schema.mutable", "true");
    System.setProperty("solr.index.updatelog.enabled", "false");

    createJettyAndHarness(tmpSolrHome, "solrconfig-managed-schema.xml", "schema-rest.xml");
  }

  @After
  public void after() throws Exception {
    solrTestRule.reset();
  }

  public void testMultipleAddFieldWithErrors() throws Exception {

    String payload =
        "{\n"
            + "    'add-field' : {\n"
            + "                 'name':'a1',\n"
            + "                 'type': 'string1',\n"
            + "                 'stored':true,\n"
            + "                 'indexed':false\n"
            + "                 },\n"
            + "    'add-field' : {\n"
            + "                 'type': 'string',\n"
            + "                 'stored':true,\n"
            + "                 'indexed':true\n"
            + "                 }\n"
            + "    }";

    String response = restTestHarness.post("/schema", json(payload));
    @SuppressWarnings({"rawtypes"})
    Map map = (Map) fromJSONString(response);
    @SuppressWarnings({"rawtypes"})
    Map error = (Map) map.get("error");
    assertNotNull("No errors", error);
    @SuppressWarnings({"rawtypes"})
    List details = (List) error.get("details");
    assertNotNull("No details", details);
    assertEquals("Wrong number of details", 2, details.size());
    @SuppressWarnings({"rawtypes"})
    List firstErrorList = (List) ((Map) details.get(0)).get("errorMessages");
    assertEquals(1, firstErrorList.size());
    assertTrue(
        ((String) firstErrorList.get(0)).contains("Field 'a1': Field type 'string1' not found.\n"));
    @SuppressWarnings({"rawtypes"})
    List secondErrorList = (List) ((Map) details.get(1)).get("errorMessages");
    assertEquals(1, secondErrorList.size());
    assertTrue(((String) secondErrorList.get(0)).contains("is a required field"));
  }

  public void testAnalyzerClass() throws Exception {
    String addFieldTypeAnalyzerWithClass =
        "{\n"
            + "'add-field-type' : {"
            + "    'name' : 'myNewTextFieldWithAnalyzerClass',\n"
            + "    'class':'solr.TextField',\n"
            + "    'analyzer' : {\n"
            + "        'luceneMatchVersion':'5.0.0',\n"
            + "        'class':'org.apache.lucene.analysis.core.WhitespaceAnalyzer'\n";
    String charFilters =
        "        'charFilters' : [{\n"
            + "            'class':'solr.PatternReplaceCharFilterFactory',\n"
            + "            'replacement':'$1$1',\n"
            + "            'pattern':'([a-zA-Z])\\\\\\\\1+'\n"
            + "        }],\n";
    String tokenizer = "        'tokenizer' : { 'class':'solr.WhitespaceTokenizerFactory' },\n";
    String filters = "        'filters' : [{ 'class':'solr.ASCIIFoldingFilterFactory' }]\n";
    String suffix = "    }\n" + "}}";

    String response =
        restTestHarness.post(
            "/schema",
            json(addFieldTypeAnalyzerWithClass + ',' + charFilters + tokenizer + filters + suffix));
    @SuppressWarnings({"rawtypes"})
    Map map = (Map) fromJSONString(response);
    @SuppressWarnings({"rawtypes"})
    Map error = (Map) map.get("error");
    assertNotNull("No errors", error);
    @SuppressWarnings({"rawtypes"})
    List details = (List) error.get("details");
    assertNotNull("No details", details);
    assertEquals("Wrong number of details", 1, details.size());
    @SuppressWarnings({"rawtypes"})
    List errorList = (List) ((Map) details.get(0)).get("errorMessages");
    assertEquals(1, errorList.size());
    assertTrue(
        ((String) errorList.get(0))
            .contains("An analyzer with a class property may not define any char filters!"));

    response =
        restTestHarness.post(
            "/schema", json(addFieldTypeAnalyzerWithClass + ',' + tokenizer + filters + suffix));
    map = (Map) fromJSONString(response);
    error = (Map) map.get("error");
    assertNotNull("No errors", error);
    details = (List) error.get("details");
    assertNotNull("No details", details);
    assertEquals("Wrong number of details", 1, details.size());
    errorList = (List) ((Map) details.get(0)).get("errorMessages");
    assertEquals(1, errorList.size());
    assertTrue(
        ((String) errorList.get(0))
            .contains("An analyzer with a class property may not define a tokenizer!"));

    response =
        restTestHarness.post(
            "/schema", json(addFieldTypeAnalyzerWithClass + ',' + filters + suffix));
    map = (Map) fromJSONString(response);
    error = (Map) map.get("error");
    assertNotNull("No errors", error);
    details = (List) error.get("details");
    assertNotNull("No details", details);
    assertEquals("Wrong number of details", 1, details.size());
    errorList = (List) ((Map) details.get(0)).get("errorMessages");
    assertEquals(1, errorList.size());
    assertTrue(
        ((String) errorList.get(0))
            .contains("An analyzer with a class property may not define any filters!"));

    response = restTestHarness.post("/schema", json(addFieldTypeAnalyzerWithClass + suffix));
    map = (Map) fromJSONString(response);
    assertNull(response, map.get("error"));

    map = getObj(restTestHarness, "myNewTextFieldWithAnalyzerClass", "fieldTypes");
    assertNotNull(map);
    @SuppressWarnings({"rawtypes"})
    Map analyzer = (Map) map.get("analyzer");
    assertEquals(
        "org.apache.lucene.analysis.core.WhitespaceAnalyzer",
        String.valueOf(analyzer.get("class")));
  }

  public void testAnalyzerByName() throws Exception {

    String addFieldTypeAnalyzer =
        "{\n"
            + "'add-field-type' : {"
            + "    'name' : 'myNewTextField',\n"
            + "    'class':'solr.TextField',\n"
            + "    'analyzer' : {\n"
            + "        'charFilters' : [{\n"
            + "                'name':'patternReplace',\n"
            + "                'replacement':'$1$1',\n"
            + "                'pattern':'([a-zA-Z])\\\\\\\\1+'\n"
            + "            }],\n"
            + "        'tokenizer' : { 'name':'whitespace' },\n"
            + "        'filters' : [{ 'name':'asciiFolding' }]\n"
            + "    }\n"
            + "}}";

    String response = restTestHarness.post("/schema", json(addFieldTypeAnalyzer));
    @SuppressWarnings({"rawtypes"})
    Map map = (Map) fromJSONString(response);
    assertNull(response, map.get("error"));

    map = getObj(restTestHarness, "myNewTextField", "fieldTypes");
    assertNotNull(map);
    @SuppressWarnings({"rawtypes"})
    Map analyzer = (Map) map.get("analyzer");
    @SuppressWarnings({"rawtypes"})
    Map tokenizer = (Map) analyzer.get("tokenizer");
    @SuppressWarnings({"rawtypes"})
    List charFilters = (List) analyzer.get("charFilters");
    @SuppressWarnings({"rawtypes"})
    List tokenFilters = (List) analyzer.get("filters");
    assertEquals("whitespace", String.valueOf(tokenizer.get("name")));
    assertEquals("patternReplace", String.valueOf(((Map) charFilters.get(0)).get("name")));
    assertEquals("asciiFolding", String.valueOf(((Map) tokenFilters.get(0)).get("name")));
  }

  public void testAnalyzerByBogusName() throws Exception {

    String addFieldTypeAnalyzer =
        "{\n"
            + "'add-field-type' : {"
            + "    'name' : 'myNewTextField',\n"
            + "    'class':'solr.TextField',\n"
            + "    'analyzer' : {\n"
            + "        'tokenizer' : { 'name':'bogus' }\n"
            + "    }\n"
            + "}}";

    String response = restTestHarness.post("/schema", json(addFieldTypeAnalyzer));
    @SuppressWarnings({"rawtypes"})
    Map map = (Map) fromJSONString(response);
    @SuppressWarnings({"rawtypes"})
    Map error = (Map) map.get("error");
    assertNotNull("No errors", error);
    @SuppressWarnings({"rawtypes"})
    List details = (List) error.get("details");
    assertNotNull("No details", details);
    assertEquals("Wrong number of details", 1, details.size());
    @SuppressWarnings({"rawtypes"})
    List errorList = (List) ((Map) details.get(0)).get("errorMessages");
    assertEquals(1, errorList.size());
    assertTrue(
        ((String) errorList.get(0))
            .contains(
                "A SPI class of type org.apache.lucene.analysis.TokenizerFactory with name 'bogus' does not exist."));
  }

  public void testAddFieldMatchingExistingDynamicField() throws Exception {
    RestTestHarness harness = restTestHarness;

    String newFieldName = "attr_non_dynamic";

    @SuppressWarnings({"rawtypes"})
    Map map = getObj(harness, newFieldName, "fields");
    assertNull("Field '" + newFieldName + "' already exists in the schema", map);

    map = getObj(harness, "attr_*", "dynamicFields");
    assertNotNull("'attr_*' dynamic field does not exist in the schema", map);

    map = getObj(harness, "boolean", "fieldTypes");
    assertNotNull("'boolean' field type does not exist in the schema", map);

    String payload =
        "{\n"
            + "    'add-field' : {\n"
            + "                 'name':'"
            + newFieldName
            + "',\n"
            + "                 'type':'boolean',\n"
            + "                 'stored':true,\n"
            + "                 'indexed':true\n"
            + "                 }\n"
            + "    }";

    String response = harness.post("/schema", json(payload));

    map = (Map) fromJSONString(response);
    assertNull(response, map.get("error"));

    map = getObj(harness, newFieldName, "fields");
    assertNotNull("Field '" + newFieldName + "' is not in the schema", map);
  }

  @SuppressWarnings({"rawtypes", "unchecked"})
  public void testIncludeMetadataOnReads() throws Exception {
    String payload =
        """
        {
          'add-field-type': {
            'name': 'metaType', 'class': 'solr.StrField',
            'meta': {'dc:description': 'type description'}
          },
          'add-field': {
            'name': 'meta_field', 'type': 'metaType', 'stored': true,
            'meta': {'dc:description': 'field description', 'ext:tags': ['a', 'b'],
                     'ext:owner': {'team': 'search'}}
          },
          'add-dynamic-field': {
            'name': '*_metadyn', 'type': 'metaType', 'stored': true,
            'meta': {'dc:description': 'dynamic description'}
          }
        }
        """;
    Map map = (Map) fromJSONString(restTestHarness.post("/schema", json(payload)));
    assertNull(map.toString(), map.get("error"));

    for (String jsonNl : List.of("flat", "map")) {
      String q = "?json.nl=" + jsonNl + "&includeMetadata=true";
      Map field = (Map) getAsMap("/schema/fields/meta_field" + q, restTestHarness).get("field");
      Map meta = (Map) field.get("meta");
      assertEquals(q, "field description", meta.get("dc:description"));
      assertEquals(q, List.of("a", "b"), meta.get("ext:tags"));
      assertEquals(q, Map.of("team", "search"), meta.get("ext:owner"));
    }

    // each read endpoint, with and without metadata
    String field = "/schema/fields/meta_field";
    String dynamicField = "/schema/dynamicfields/*_metadyn";
    String fieldType = "/schema/fieldtypes/metaType";

    // by default, metadata is left out
    assertFalse(hasMeta(getAsMap(field, restTestHarness), "field"));
    assertFalse(hasMeta(getAsMap(dynamicField, restTestHarness), "dynamicField"));
    assertFalse(hasMeta(getAsMap(fieldType, restTestHarness), "fieldType"));
    assertFalse(hasMetaIn(getAsMap("/schema/fields", restTestHarness), "fields", "meta_field"));
    assertNull(((Map) getAsMap("/schema", restTestHarness).get("schema")).get("meta"));
    for (boolean include : List.of(true, false)) {
      String q = "?includeMetadata=" + include;
      assertEquals(include, hasMeta(getAsMap(field + q, restTestHarness), "field"));
      assertEquals(include, hasMeta(getAsMap(dynamicField + q, restTestHarness), "dynamicField"));
      assertEquals(include, hasMeta(getAsMap(fieldType + q, restTestHarness), "fieldType"));
      assertEquals(
          include,
          hasMeta(
              getAsMap("/schema/fields/meta_field" + q + "&showDefaults=true", restTestHarness),
              "field"));

      Map fields = getAsMap("/schema/fields" + q, restTestHarness);
      assertEquals(include, hasMetaIn(fields, "fields", "meta_field"));
      Map dynamicFields = getAsMap("/schema/dynamicfields" + q, restTestHarness);
      assertEquals(include, hasMetaIn(dynamicFields, "dynamicFields", "*_metadyn"));
      Map fieldTypes = getAsMap("/schema/fieldtypes" + q, restTestHarness);
      assertEquals(include, hasMetaIn(fieldTypes, "fieldTypes", "metaType"));

      Map schema = (Map) getAsMap("/schema" + q, restTestHarness).get("schema");
      assertEquals(include, hasMetaIn(schema, "fields", "meta_field"));
      assertEquals(include, hasMetaIn(schema, "dynamicFields", "*_metadyn"));
      assertEquals(include, hasMetaIn(schema, "fieldTypes", "metaType"));
    }

    // the schema.xml format reproduces the schema, so it has metadata unless told otherwise
    assertTrue(restTestHarness.query("/schema?wt=schema.xml").contains("field description"));
    assertTrue(
        restTestHarness
            .query("/schema?wt=schema.xml&includeMetadata=true")
            .contains("field description"));
    assertFalse(
        restTestHarness
            .query("/schema?wt=schema.xml&includeMetadata=false")
            .contains("field description"));

    // with includeDynamic, dynamic field instances follow the parameter too
    Map withDynamic =
        getAsMap("/schema/fields?includeDynamic=true&includeMetadata=false", restTestHarness);
    for (Object f : (List) withDynamic.get("fields")) {
      assertNull(f.toString(), ((Map) f).get("meta"));
    }

    // meta=true is the unrelated package-info switch: it leaves metadata alone
    Map packageInfo = getAsMap(field + "?meta=true&includeMetadata=true", restTestHarness);
    assertEquals(
        "field description",
        ((Map) ((Map) packageInfo.get("field")).get("meta")).get("dc:description"));
    assertFalse(
        hasMeta(getAsMap(field + "?meta=true&includeMetadata=false", restTestHarness), "field"));

    // the stored schema is not affected by reads that leave metadata out
    Map reread = getAsMap(field + "?includeMetadata=true", restTestHarness);
    assertTrue(hasMeta(reread, "field"));
  }

  @SuppressWarnings({"rawtypes", "unchecked"})
  public void testDerivedRoleOnReads() throws Exception {
    String both = "?includeMetadata=true&showSolrMetadata=true";
    Map version = (Map) getAsMap("/schema/fields/_version_" + both, restTestHarness).get("field");
    assertEquals(Map.of("solr:role", "version", "solr:internal", true), version.get("meta"));
    Map id = (Map) getAsMap("/schema/fields/id" + both, restTestHarness).get("field");
    assertEquals(Map.of("solr:role", "uniqueKey"), id.get("meta"));
    assertTrue(
        hasMetaIn(getAsMap("/schema/fields" + both, restTestHarness), "fields", "_version_"));
    Map schema = (Map) getAsMap("/schema" + both, restTestHarness).get("schema");
    assertTrue(hasMetaIn(schema, "fields", "_version_"));
    assertFalse(
        hasMetaIn(
            (Map) getAsMap("/schema?includeMetadata=true", restTestHarness).get("schema"),
            "fields",
            "_version_"));

    for (String q :
        List.of(
            "",
            "?includeMetadata=true",
            "?showSolrMetadata=true",
            "?includeMetadata=true&showDefaults=true")) {
      assertFalse(q, hasMeta(getAsMap("/schema/fields/_version_" + q, restTestHarness), "field"));
    }

    // what the read returned can be sent back, and nothing is stored
    String payload =
        "{'replace-field': {'name': '_version_', 'type': 'long', 'indexed': true, 'stored': true,"
            + " 'meta': {'solr:role': 'version', 'solr:internal': true}}}";
    Map map = (Map) fromJSONString(restTestHarness.post("/schema", json(payload)));
    assertNull(map.toString(), map.get("error"));
    assertFalse(
        hasMeta(
            getAsMap("/schema/fields/_version_?includeMetadata=true", restTestHarness), "field"));
    assertFalse(restTestHarness.query("/schema?wt=schema.xml").contains("solr:role"));

    // the schema's metadata gets solr:prefix, which can be sent back with set-schema-meta
    Map prefixes = Map.of("dc", "http://purl.org/dc/terms/", "solr", "http://solr.apache.org/");
    assertEquals(Map.of("solr:prefix", prefixes), schema.get("meta"));
    assertNull(
        ((Map) getAsMap("/schema?includeMetadata=true", restTestHarness).get("schema"))
            .get("meta"));
    payload =
        "{'set-schema-meta': {'meta': {'dc:title': 'Bulk',"
            + " 'solr:prefix': {'dc': 'http://purl.org/dc/terms/', 'solr': 'http://solr.apache.org/'}}}}";
    map = (Map) fromJSONString(restTestHarness.post("/schema", json(payload)));
    assertNull(map.toString(), map.get("error"));
    assertEquals(
        Map.of("dc:title", "Bulk"),
        ((Map) getAsMap("/schema?includeMetadata=true", restTestHarness).get("schema"))
            .get("meta"));
    assertEquals(
        Map.of("dc:title", "Bulk", "solr:prefix", prefixes),
        ((Map) getAsMap("/schema" + both, restTestHarness).get("schema")).get("meta"));
    assertFalse(restTestHarness.query("/schema?wt=schema.xml").contains("solr:prefix"));
    // a schema file never gets the derived keys
    for (String q :
        List.of("&showSolrMetadata=true", "&showSolrMetadata=true&includeMetadata=true")) {
      String xml = restTestHarness.query("/schema?wt=schema.xml" + q);
      assertTrue(xml, xml.contains("Bulk"));
      assertFalse(xml, xml.contains("solr:"));
    }
    payload = "{'set-schema-meta': {'meta': {'solr:prefix': {'dc': 'urn:other'}}}}";
    map = (Map) fromJSONString(restTestHarness.post("/schema", json(payload)));
    assertNotNull(map.get("error"));
    assertTrue(map.toString(), map.toString().contains("'meta/solr:prefix' is derived by Solr"));
  }

  @SuppressWarnings({"rawtypes"})
  public void testReindexRequiredIsReportedForMetadataOnlyChanges() throws Exception {
    String add =
        """
        {'add-field': {'name': 'reindex_field', 'type': 'string', 'stored': true,
                       'meta': {'dc:description': 'one'}}}
        """;
    Map map = (Map) fromJSONString(restTestHarness.post("/schema", json(add)));
    assertNull(map.toString(), map.get("error"));
    assertNull(
        "an addition changes more than metadata",
        ((Map) map.get("responseHeader")).get("reindexRequired"));

    String replaceMeta =
        """
        {'replace-field': {'name': 'reindex_field', 'type': 'string', 'stored': true,
                           'meta': {'dc:description': 'two'}}}
        """;
    map = (Map) fromJSONString(restTestHarness.post("/schema", json(replaceMeta)));
    assertNull(map.toString(), map.get("error"));
    assertEquals(Boolean.FALSE, ((Map) map.get("responseHeader")).get("reindexRequired"));

    String replaceKeepingMeta =
        "{'replace-field': {'name': 'reindex_field', 'type': 'string', 'stored': true}}";
    map = (Map) fromJSONString(restTestHarness.post("/schema", json(replaceKeepingMeta)));
    assertEquals(Boolean.FALSE, ((Map) map.get("responseHeader")).get("reindexRequired"));
    Map field =
        (Map)
            getAsMap("/schema/fields/reindex_field?includeMetadata=true", restTestHarness)
                .get("field");
    assertEquals("two", ((Map) field.get("meta")).get("dc:description"));

    String replaceDefinition =
        "{'replace-field': {'name': 'reindex_field', 'type': 'string', 'stored': false}}";
    map = (Map) fromJSONString(restTestHarness.post("/schema", json(replaceDefinition)));
    assertNull(map.toString(), ((Map) map.get("responseHeader")).get("reindexRequired"));

    // a batch is metadata-only only when every command is
    String mixed =
        """
        {'replace-field': {'name': 'reindex_field', 'type': 'string', 'stored': false,
                           'meta': {'dc:description': 'three'}},
         'add-field': {'name': 'reindex_other', 'type': 'string'}}
        """;
    map = (Map) fromJSONString(restTestHarness.post("/schema", json(mixed)));
    assertNull(map.toString(), ((Map) map.get("responseHeader")).get("reindexRequired"));
  }

  @SuppressWarnings({"rawtypes"})
  public void testSetSchemaMeta() throws Exception {
    String set =
        "{'set-schema-meta': {'meta': {'dc:description': 'the schema', 'ext:tags': ['a']}}}";
    Map map = (Map) fromJSONString(restTestHarness.post("/schema", json(set)));
    assertNull(map.toString(), map.get("error"));
    assertEquals(Boolean.FALSE, ((Map) map.get("responseHeader")).get("reindexRequired"));

    Map schema = (Map) getAsMap("/schema?includeMetadata=true", restTestHarness).get("schema");
    assertEquals("the schema", ((Map) schema.get("meta")).get("dc:description"));
    assertEquals(List.of("a"), ((Map) schema.get("meta")).get("ext:tags"));

    schema = (Map) getAsMap("/schema", restTestHarness).get("schema");
    assertNull(schema.get("meta"));

    // a bulk-only command: it needs meta, and an invalid meta changes nothing
    map = (Map) fromJSONString(restTestHarness.post("/schema", json("{'set-schema-meta': {}}")));
    assertNotNull(map.toString(), map.get("error"));
    map =
        (Map)
            fromJSONString(
                restTestHarness.post(
                    "/schema", json("{'set-schema-meta': {'meta': {'bogus': 'x'}}}")));
    assertTrue(map.toString(), map.get("error").toString().contains("bogus"));
    schema = (Map) getAsMap("/schema?includeMetadata=true", restTestHarness).get("schema");
    assertEquals("the schema", ((Map) schema.get("meta")).get("dc:description"));

    // an empty meta clears it
    map =
        (Map)
            fromJSONString(
                restTestHarness.post("/schema", json("{'set-schema-meta': {'meta': {}}}")));
    assertNull(map.toString(), map.get("error"));
    schema = (Map) getAsMap("/schema?includeMetadata=true", restTestHarness).get("schema");
    assertNull(schema.get("meta"));
  }

  @SuppressWarnings({"rawtypes"})
  public void testInvalidMetadataErrorsNameTheElementAndTheKey() throws Exception {
    String setup =
        """
        {'add-field-type': {'name': 'errType', 'class': 'solr.StrField'},
         'add-field': {'name': 'err_field', 'type': 'errType'},
         'add-dynamic-field': {'name': '*_errdyn', 'type': 'errType'}}
        """;
    Map map = (Map) fromJSONString(restTestHarness.post("/schema", json(setup)));
    assertNull(map.toString(), map.get("error"));

    String[][] commands = {
      {"add-field", "{'name': 'err_new', 'type': 'errType'", "err_new"},
      {"replace-field", "{'name': 'err_field', 'type': 'errType'", "err_field"},
      {"add-dynamic-field", "{'name': '*_errnew', 'type': 'errType'", "*_errnew"},
      {"replace-dynamic-field", "{'name': '*_errdyn', 'type': 'errType'", "*_errdyn"},
      {"add-field-type", "{'name': 'errNew', 'class': 'solr.StrField'", "errNew"},
      {"replace-field-type", "{'name': 'errType', 'class': 'solr.StrField'", "errType"},
      {"set-schema-meta", "{", "schema"},
    };
    for (String[] c : commands) {
      for (String bad : List.of("solr:role", "bogus")) {
        String meta = (c[1].endsWith("{") ? "" : ", ") + "'meta': {'" + bad + "': 'v'}}";
        String payload = "{'" + c[0] + "': " + c[1] + meta + "}";
        map = (Map) fromJSONString(restTestHarness.post("/schema", json(payload)));
        Map error = (Map) map.get("error");
        assertNotNull(payload + " -> " + map, error);
        assertEquals(payload, 400L, ((Number) error.get("code")).longValue());
        // the details carry the messages; the echoed command alone must not satisfy this
        String messages = ((List) error.get("details")).toString();
        String errorMessages = messages.substring(messages.indexOf("errorMessages"));
        assertTrue(payload + " -> " + errorMessages, errorMessages.contains(bad));
        assertTrue(payload + " -> " + errorMessages, errorMessages.contains(c[2]));
      }
    }
    // nothing was changed by the failures
    assertNull(getAsMap("/schema/fields/err_new", restTestHarness).get("field"));
  }

  @SuppressWarnings({"rawtypes"})
  public void testUnknownPropertiesOfFixedPropertyCommandsAreRejected() throws Exception {
    String setup =
        """
        {'add-field-type': {'name': 'unkType', 'class': 'solr.StrField'},
         'add-field': [{'name': 'unk_src', 'type': 'string'},
                       {'name': 'unk_dest', 'type': 'string'},
                       {'name': 'unk_dest2', 'type': 'string'}],
         'add-dynamic-field': {'name': '*_unkdyn', 'type': 'string'},
         'add-copy-field': {'source': 'unk_src', 'dest': 'unk_dest'},
         'set-schema-meta': {'meta': {'dc:description': 'before'}}}
        """;
    Map map = (Map) fromJSONString(restTestHarness.post("/schema", json(setup)));
    assertNull(map.toString(), map.get("error"));
    Object before = getAsMap("/schema?includeMetadata=true", restTestHarness).get("schema");

    String[][] commands = {
      {"add-copy-field", "'source': 'unk_src', 'dest': 'unk_dest2'"},
      {"delete-copy-field", "'source': 'unk_src', 'dest': 'unk_dest'"},
      {"delete-field", "'name': 'unk_dest2'"},
      {"delete-dynamic-field", "'name': '*_unkdyn'"},
      {"delete-field-type", "'name': 'unkType'"},
      {"set-schema-meta", "'meta': {'dc:description': 'after'}"},
    };
    for (String[] c : commands) {
      String errors = schemaErrors("{'" + c[0] + "': {" + c[1] + ", 'bogus': 'x'}}");
      assertThat(errors, containsString("Unknown property 'bogus' in '" + c[0] + "'"));
    }

    // a misspelled required property is named, rather than reported as missing
    assertThat(
        schemaErrors("{'add-copy-field': {'src': 'unk_src', 'dest': 'unk_dest2'}}"),
        containsString("Unknown property 'src' in 'add-copy-field'"));

    String copyFieldErrors =
        schemaErrors(
            "{'add-copy-field': {'source': 'title', 'dest': 'text', 'maxchars': 10,"
                + " 'meta': {'dc:description': 'x'}}}");
    assertThat(
        copyFieldErrors,
        containsString(
            "Unknown properties 'maxchars', 'meta' in 'add-copy-field':"
                + " only 'source', 'dest' and 'maxChars' are allowed"));
    assertThat(copyFieldErrors, containsString("copyField rules have no metadata"));

    // a bad command makes the whole batch fail
    assertThat(
        schemaErrors(
            "{'add-field': {'name': 'unk_new', 'type': 'string'},"
                + " 'delete-field': {'name': 'unk_dest2', 'bogus': 'x'}}"),
        containsString("Unknown property 'bogus' in 'delete-field'"));
    String copy = "'add-copy-field': {'source': 'title', 'dest': 'unk_dest2'}";
    String badDelete = "'delete-field': {'name': 'unk_dest2', 'bogus': 'x'}";
    for (String batch :
        List.of("{" + copy + ", " + badDelete + "}", "{" + badDelete + ", " + copy + "}")) {
      assertThat(schemaErrors(batch), containsString("Unknown property 'bogus'"));
    }

    assertEquals(before, getAsMap("/schema?includeMetadata=true", restTestHarness).get("schema"));
  }

  public void testInvalidCopyFieldMaxCharsIsABadRequest() throws Exception {
    Map<?, ?> map =
        (Map<?, ?>)
            fromJSONString(
                restTestHarness.post(
                    "/schema",
                    json(
                        "{'add-copy-field': {'source': 'title', 'dest': 'text', 'maxChars': 'abc'}}")));
    Map<?, ?> error = (Map<?, ?>) map.get("error");
    assertNotNull(map.toString(), error);
    assertEquals(map.toString(), 400L, ((Number) error.get("code")).longValue());
    assertThat(error.get("msg").toString(), containsString("maxChars"));
  }

  /** Posts a request that must fail with 400, and returns the messages without the commands. */
  private static String schemaErrors(String payload) throws Exception {
    Map<?, ?> map = (Map<?, ?>) fromJSONString(restTestHarness.post("/schema", json(payload)));
    Map<?, ?> error = (Map<?, ?>) map.get("error");
    assertNotNull(payload + " -> " + map, error);
    assertEquals(payload, 400L, ((Number) error.get("code")).longValue());
    return ((List<?>) error.get("details"))
        .stream()
            .map(d -> String.valueOf(((Map<?, ?>) d).get("errorMessages")))
            .toList()
            .toString();
  }

  @SuppressWarnings({"rawtypes"})
  public void testUnknownCommandIsABadRequest() throws Exception {
    Map map =
        (Map) fromJSONString(restTestHarness.post("/schema", json("{'no-such-command': {}}")));
    Map error = (Map) map.get("error");
    assertEquals(map.toString(), 400L, ((Number) error.get("code")).longValue());
    assertTrue(map.toString(), error.get("msg").toString().contains("no-such-command"));
  }

  @SuppressWarnings({"rawtypes"})
  private static boolean hasMeta(Map response, String key) {
    return ((Map) response.get(key)).get("meta") != null;
  }

  @SuppressWarnings({"rawtypes"})
  private static boolean hasMetaIn(Map response, String key, String name) {
    for (Object o : (List) response.get(key)) {
      Map m = (Map) o;
      if (name.equals(m.get("name"))) {
        return m.get("meta") != null;
      }
    }
    fail("'" + name + "' not in " + key);
    return false;
  }

  public void testAddIllegalDynamicField() throws Exception {
    RestTestHarness harness = restTestHarness;

    String newFieldName = "illegal";

    String payload =
        "{\n"
            + "    'add-dynamic-field' : {\n"
            + "                 'name':'"
            + newFieldName
            + "',\n"
            + "                 'type':'string',\n"
            + "                 'stored':true,\n"
            + "                 'indexed':true\n"
            + "                 }\n"
            + "    }";

    String response = harness.post("/schema", json(payload));
    @SuppressWarnings({"rawtypes"})
    Map map = (Map) fromJSONString(response);
    assertNotNull(response, map.get("error"));

    map = getObj(harness, newFieldName, "dynamicFields");
    assertNull(newFieldName + " illegal dynamic field should not have been added to schema", map);
  }

  @SuppressWarnings({"rawtypes"})
  public void testAddIllegalFields() throws Exception {
    RestTestHarness harness = restTestHarness;

    // 1. Make sure you can't create a new field with an asterisk in its name
    String newFieldName = "asterisk*";

    String payload =
        "{\n"
            + "    'add-field' : {\n"
            + "         'name':'"
            + newFieldName
            + "',\n"
            + "         'type':'string',\n"
            + "         'stored':true,\n"
            + "         'indexed':true\n"
            + "     }\n"
            + "}";

    String response = harness.post("/schema", json(payload));
    Map map = (Map) fromJSONString(response);
    assertNotNull(response, map.get("error"));

    map = getObj(harness, newFieldName, "fields");
    assertNull(newFieldName + " illegal dynamic field should not have been added to schema", map);

    // 2. Make sure you get an error when you try to create a field that already exists
    // Make sure 'wdf_nocase' field exists
    newFieldName = "wdf_nocase";
    Map m = getObj(harness, newFieldName, "fields");
    assertNotNull("'" + newFieldName + "' field does not exist in the schema", m);

    payload =
        "{\n"
            + "    'add-field' : {\n"
            + "         'name':'"
            + newFieldName
            + "',\n"
            + "         'type':'string',\n"
            + "         'stored':true,\n"
            + "         'indexed':true\n"
            + "     }\n"
            + "}";

    response = harness.post("/schema", json(payload));
    map = (Map) fromJSONString(response);
    assertNotNull(response, map.get("error"));
  }

  @SuppressWarnings({"rawtypes"})
  public void testAddFieldWithExistingCatchallDynamicField() throws Exception {
    RestTestHarness harness = restTestHarness;

    String newFieldName = "NewField1";

    Map map = getObj(harness, newFieldName, "fields");
    assertNull("Field '" + newFieldName + "' already exists in the schema", map);

    map = getObj(harness, "*", "dynamicFields");
    assertNull("'*' dynamic field already exists in the schema", map);

    map = getObj(harness, "string", "fieldTypes");
    assertNotNull("'boolean' field type does not exist in the schema", map);

    map = getObj(harness, "boolean", "fieldTypes");
    assertNotNull("'boolean' field type does not exist in the schema", map);

    String payload =
        "{\n"
            + "    'add-dynamic-field' : {\n"
            + "         'name':'*',\n"
            + "         'type':'string',\n"
            + "         'stored':true,\n"
            + "         'indexed':true\n"
            + "    }\n"
            + "}";

    String response = harness.post("/schema", json(payload));

    map = (Map) fromJSONString(response);
    assertNull(response, map.get("error"));

    map = getObj(harness, "*", "dynamicFields");
    assertNotNull("Dynamic field '*' is not in the schema", map);

    payload =
        "{\n"
            + "    'add-field' : {\n"
            + "                 'name':'"
            + newFieldName
            + "',\n"
            + "                 'type':'boolean',\n"
            + "                 'stored':true,\n"
            + "                 'indexed':true\n"
            + "                 }\n"
            + "    }";

    response = harness.post("/schema", json(payload));

    map = (Map) fromJSONString(response);
    assertNull(response, map.get("error"));

    map = getObj(harness, newFieldName, "fields");
    assertNotNull("Field '" + newFieldName + "' is not in the schema", map);
  }

  @SuppressWarnings({"unchecked", "rawtypes"})
  public void testMultipleCommands() throws Exception {
    RestTestHarness harness = restTestHarness;

    Map m = getObj(harness, "wdf_nocase", "fields");
    assertNotNull("'wdf_nocase' field does not exist in the schema", m);

    m = getObj(harness, "wdf_nocase", "fieldTypes");
    assertNotNull("'wdf_nocase' field type does not exist in the schema", m);

    m = getObj(harness, "boolean", "fieldTypes");
    assertNotNull("'boolean' field type does not exist in the schema", m);
    assertNull(m.get("sortMissingFirst"));
    assertTrue((Boolean) m.get("sortMissingLast"));

    m = getObj(harness, "name", "fields");
    assertNotNull("'name' field does not exist in the schema", m);
    assertEquals("nametext", m.get("type"));

    m = getObj(harness, "bind", "fields");
    assertNotNull("'bind' field does not exist in the schema", m);
    assertEquals("boolean", m.get("type"));

    m = getObj(harness, "attr_*", "dynamicFields");
    assertNotNull("'attr_*' dynamic field does not exist in the schema", m);
    assertEquals("text", m.get("type"));

    List l = getSourceCopyFields(harness, "*_i");
    Set s = new HashSet();
    assertEquals(4, l.size());
    s.add(((Map) l.get(0)).get("dest"));
    s.add(((Map) l.get(1)).get("dest"));
    s.add(((Map) l.get(2)).get("dest"));
    s.add(((Map) l.get(3)).get("dest"));
    assertTrue(s.contains("title"));
    assertTrue(s.contains("*_s"));

    String payload =
        "{\n"
            + "          'add-field' : {\n"
            + "                       'name':'a1',\n"
            + "                       'type': 'string',\n"
            + "                       'stored':true,\n"
            + "                       'indexed':false\n"
            + "                       },\n"
            + "          'add-field' : {\n"
            + "                       'name':'a2',\n"
            + "                       'type': 'string',\n"
            + "                       'stored':true,\n"
            + "                       'indexed':true,\n"
            + "                       'uninvertible':true,\n"
            + "                       },\n"
            + "          'add-dynamic-field' : {\n"
            + "                       'name' :'*_lol',\n"
            + "                       'type':'string',\n"
            + "                       'stored':true,\n"
            + "                       'indexed':true,\n"
            + "                       'uninvertible':false,\n"
            + "                       },\n"
            + "          'add-copy-field' : {\n"
            + "                       'source' :'a1',\n"
            + "                       'dest':['a2','hello_lol']\n"
            + "                       },\n"
            + "          'add-field-type' : {\n"
            + "                       'name' :'mystr',\n"
            + "                       'class' : 'solr.StrField',\n"
            + "                       'sortMissingLast':'true'\n"
            + "                       },\n"
            + "          'add-field-type' : {"
            + "                       'name' : 'myNewTxtField',\n"
            + "                       'class':'solr.TextField',\n"
            + "                       'positionIncrementGap':'100',\n"
            + "                       'indexAnalyzer' : {\n"
            + "                               'charFilters':[\n"
            + "                                          {\n"
            + "                                           'class':'solr.PatternReplaceCharFilterFactory',\n"
            + "                                           'replacement':'$1$1',\n"
            + "                                           'pattern':'([a-zA-Z])\\\\\\\\1+'\n"
            + "                                          }\n"
            + "                                         ],\n"
            + "                               'tokenizer':{'class':'solr.WhitespaceTokenizerFactory'},\n"
            + "                               'filters':[\n"
            + "                                          {\n"
            + "                                           'class':'solr.WordDelimiterGraphFilterFactory',\n"
            + "                                           'preserveOriginal':'0'\n"
            + "                                          },\n"
            + "                                          {\n"
            + "                                           'class':'solr.StopFilterFactory',\n"
            + "                                           'words':'stopwords.txt',\n"
            + "                                           'ignoreCase':'true'\n"
            + "                                          },\n"
            + "                                          {'class':'solr.LowerCaseFilterFactory'},\n"
            + "                                          {'class':'solr.ASCIIFoldingFilterFactory'},\n"
            + "                                          {'class':'solr.KStemFilterFactory'},\n"
            + "                                          {'class':'solr.FlattenGraphFilterFactory'}\n"
            + "                                         ]\n"
            + "                               },\n"
            + "                       'queryAnalyzer' : {\n"
            + "                               'charFilters':[\n"
            + "                                          {\n"
            + "                                           'class':'solr.PatternReplaceCharFilterFactory',\n"
            + "                                           'replacement':'$1$1',\n"
            + "                                           'pattern':'([a-zA-Z])\\\\\\\\1+'\n"
            + "                                          }\n"
            + "                                         ],\n"
            + "                               'tokenizer':{'class':'solr.WhitespaceTokenizerFactory'},\n"
            + "                               'filters':[\n"
            + "                                          {\n"
            + "                                           'class':'solr.WordDelimiterGraphFilterFactory',\n"
            + "                                           'preserveOriginal':'0'\n"
            + "                                          },\n"
            + "                                          {\n"
            + "                                           'class':'solr.StopFilterFactory',\n"
            + "                                           'words':'stopwords.txt',\n"
            + "                                           'ignoreCase':'true'\n"
            + "                                          },\n"
            + "                                          {'class':'solr.LowerCaseFilterFactory'},\n"
            + "                                          {'class':'solr.ASCIIFoldingFilterFactory'},\n"
            + "                                          {'class':'solr.KStemFilterFactory'}\n"
            + "                                         ]\n"
            + "                               }\n"
            + "                       },\n"
            + "          'add-field' : {\n"
            + "                       'name':'a3',\n"
            + "                       'type': 'myNewTxtField',\n"
            + "                       'stored':true,\n"
            + "                       'indexed':true\n"
            + "                       },\n"
            + "          'add-field-type' : {"
            + "                       'name' : 'myWhitespaceTxtField',\n"
            + "                       'class':'solr.TextField',\n"
            + "                       'uninvertible':false,\n"
            + "                       'analyzer' : {'class' : 'org.apache.lucene.analysis.core.WhitespaceAnalyzer'}\n"
            + "                       },\n"
            + "          'add-field' : {\n"
            + "                       'name':'a5',\n"
            + "                       'type': 'myWhitespaceTxtField',\n"
            + "                       'stored':true\n"
            + "                       },\n"
            + "          'add-field-type' : {"
            + "                       'name' : 'mySimField',\n"
            + "                       'class':'solr.TextField',\n"
            + "                       'analyzer' : {'tokenizer':{'class':'solr.WhitespaceTokenizerFactory'}},\n"
            + "                       'similarity' : {'class':'org.apache.lucene.misc.SweetSpotSimilarity'}\n"
            + "                       },\n"
            + "          'add-field' : {\n"
            + "                       'name':'a4',\n"
            + "                       'type': 'mySimField',\n"
            + "                       'stored':true,\n"
            + "                       'indexed':true\n"
            + "                       },\n"
            + "          'delete-field' : {'name':'wdf_nocase'},\n"
            + "          'delete-field-type' : {'name':'wdf_nocase'},\n"
            + "          'delete-dynamic-field' : {'name':'*_tt'},\n"
            + "          'delete-copy-field' : {'source':'a1', 'dest':'a2'},\n"
            + "          'delete-copy-field' : {'source':'*_i', 'dest':['title', '*_s']},\n"
            + "          'replace-field-type' : {\n"
            + "                       'name':'boolean',\n"
            + "                       'class':'solr.BoolField',\n"
            + "                       'sortMissingFirst':true\n"
            + "                       },\n"
            + "          'replace-field' : {\n"
            + "                       'name':'name',\n"
            + "                       'type':'string',\n"
            + "                       'indexed':true,\n"
            + "                       'stored':true\n"
            + "                       },\n"
            + "          'replace-dynamic-field' : {\n"
            + "                       'name':'attr_*',\n"
            + "                       'type':'string',\n"
            + "                       'indexed':true,\n"
            + "                       'stored':true,\n"
            + "                       'multiValued':true\n"
            + "                       }\n"
            + "          }\n";

    String response = harness.post("/schema", json(payload));

    Map map = (Map) fromJSONString(response);
    assertNull(response, map.get("error"));

    m = getObj(harness, "a1", "fields");
    assertNotNull("field a1 not created", m);

    assertEquals("string", m.get("type"));
    assertEquals(Boolean.TRUE, m.get("stored"));
    assertEquals(Boolean.FALSE, m.get("indexed"));

    m = getObj(harness, "a2", "fields");
    assertNotNull("field a2 not created", m);

    assertEquals("string", m.get("type"));
    assertEquals(Boolean.TRUE, m.get("stored"));
    assertEquals(Boolean.TRUE, m.get("indexed"));
    assertEquals(Boolean.TRUE, m.get("uninvertible"));

    m = getObj(harness, "*_lol", "dynamicFields");
    assertNotNull("field *_lol not created", m);

    assertEquals("string", m.get("type"));
    assertEquals(Boolean.TRUE, m.get("stored"));
    assertEquals(Boolean.TRUE, m.get("indexed"));
    assertEquals(Boolean.FALSE, m.get("uninvertible"));

    l = getSourceCopyFields(harness, "a1");
    s = new HashSet();
    assertEquals(1, l.size());
    s.add(((Map) l.get(0)).get("dest"));
    assertTrue(s.contains("hello_lol"));

    l = getSourceCopyFields(harness, "*_i");
    s = new HashSet();
    assertEquals(2, l.size());
    s.add(((Map) l.get(0)).get("dest"));
    s.add(((Map) l.get(1)).get("dest"));
    assertFalse(s.contains("title"));
    assertFalse(s.contains("*_s"));

    m = getObj(harness, "mystr", "fieldTypes");
    assertNotNull(m);
    assertEquals("solr.StrField", m.get("class"));
    assertEquals("true", String.valueOf(m.get("sortMissingLast")));

    m = getObj(harness, "myNewTxtField", "fieldTypes");
    assertNotNull(m);

    m = getObj(harness, "a3", "fields");
    assertNotNull("field a3 not created", m);
    assertEquals("myNewTxtField", m.get("type"));

    m = getObj(harness, "mySimField", "fieldTypes");
    assertNotNull(m);
    m = (Map) m.get("similarity");
    assertNotNull(m);
    assertEquals(SweetSpotSimilarity.class.getName(), m.get("class"));

    m = getObj(harness, "a4", "fields");
    assertNotNull("field a4 not created", m);
    assertEquals("mySimField", m.get("type"));
    assertFieldSimilarity("a4", SweetSpotSimilarity.class);

    m = getObj(harness, "myWhitespaceTxtField", "fieldTypes");
    assertNotNull(m);
    assertEquals(Boolean.FALSE, m.get("uninvertible"));
    assertNull(m.get("similarity")); // unspecified, expect default

    m = getObj(harness, "a5", "fields");
    assertNotNull("field a5 not created", m);
    assertEquals("myWhitespaceTxtField", m.get("type"));
    // inherited, but API shouldn't return w/o explicit showDefaults
    assertNull(m.get("uninvertible"));
    assertFieldSimilarity("a5", BM25Similarity.class); // unspecified, expect default

    m = getObj(harness, "wdf_nocase", "fields");
    assertNull("field 'wdf_nocase' not deleted", m);

    m = getObj(harness, "wdf_nocase", "fieldTypes");
    assertNull("field type 'wdf_nocase' not deleted", m);

    m = getObj(harness, "*_tt", "dynamicFields");
    assertNull("dynamic field '*_tt' not deleted", m);

    m = getObj(harness, "boolean", "fieldTypes");
    assertNotNull("'boolean' field type does not exist in the schema", m);
    assertNull(m.get("sortMissingLast"));
    assertTrue((Boolean) m.get("sortMissingFirst"));

    // this field will be rebuilt when "boolean" field type is replaced
    m = getObj(harness, "bind", "fields");
    assertNotNull("'bind' field does not exist in the schema", m);

    m = getObj(harness, "name", "fields");
    assertNotNull("'name' field does not exist in the schema", m);
    assertEquals("string", m.get("type"));

    m = getObj(harness, "attr_*", "dynamicFields");
    assertNotNull("'attr_*' dynamic field does not exist in the schema", m);
    assertEquals("string", m.get("type"));
  }

  public void testCopyFieldRules() throws Exception {
    RestTestHarness harness = restTestHarness;

    @SuppressWarnings({"rawtypes"})
    Map m = getObj(harness, "name", "fields");
    assertNotNull("'name' field does not exist in the schema", m);

    m = getObj(harness, "bind", "fields");
    assertNotNull("'bind' field does not exist in the schema", m);

    @SuppressWarnings({"rawtypes"})
    List l = getSourceCopyFields(harness, "bleh_s");
    assertTrue("'bleh_s' copyField rule exists in the schema", l.isEmpty());

    String payload =
        "{\n"
            + "          'add-copy-field' : {\n"
            + "                       'source' :'bleh_s',\n"
            + "                       'dest':'name'\n"
            + "                       }\n"
            + "          }\n";
    String response = harness.post("/schema", json(payload));

    @SuppressWarnings({"rawtypes"})
    Map map = (Map) fromJSONString(response);
    assertNull(response, map.get("error"));

    l = getSourceCopyFields(harness, "bleh_s");
    assertFalse("'bleh_s' copyField rule doesn't exist", l.isEmpty());
    assertEquals("bleh_s", ((Map) l.get(0)).get("source"));
    assertEquals("name", ((Map) l.get(0)).get("dest"));

    // delete copy field rule
    payload =
        "{\n"
            + "          'delete-copy-field' : {\n"
            + "                       'source' :'bleh_s',\n"
            + "                       'dest':'name'\n"
            + "                       }\n"
            + "          }\n";

    response = harness.post("/schema", json(payload));
    map = (Map) fromJSONString(response);
    assertNull(response, map.get("error"));
    l = getSourceCopyFields(harness, "bleh_s");
    assertTrue("'bleh_s' copyField rule exists in the schema", l.isEmpty());

    // copy and delete with multiple destination
    payload =
        "{\n"
            + "          'add-copy-field' : {\n"
            + "                       'source' :'bleh_s',\n"
            + "                       'dest':['name','bind']\n"
            + "                       }\n"
            + "          }\n";
    response = harness.post("/schema", json(payload));
    map = (Map) fromJSONString(response);
    assertNull(response, map.get("error"));

    l = getSourceCopyFields(harness, "bleh_s");
    assertEquals(2, l.size());

    payload =
        "{\n"
            + "          'delete-copy-field' : {\n"
            + "                       'source' :'bleh_s',\n"
            + "                       'dest':['name','bind']\n"
            + "                       }\n"
            + "          }\n";

    response = harness.post("/schema", json(payload));
    map = (Map) fromJSONString(response);
    assertNull(response, map.get("error"));
    l = getSourceCopyFields(harness, "bleh_s");
    assertTrue("'bleh_s' copyField rule exists in the schema", l.isEmpty());
  }

  @SuppressWarnings({"rawtypes"})
  public void testCopyFieldWithReplace() throws Exception {
    RestTestHarness harness = restTestHarness;
    String newFieldName = "test_solr_14950";

    // add-field-type
    String addFieldTypeAnalyzer =
        "{\n"
            + "'add-field-type' : {"
            + "    'name' : 'myNewTextField',\n"
            + "    'class':'solr.TextField',\n"
            + "    'analyzer' : {\n"
            + "        'charFilters' : [{\n"
            + "                'name':'patternReplace',\n"
            + "                'replacement':'$1$1',\n"
            + "                'pattern':'([a-zA-Z])\\\\\\\\1+'\n"
            + "            }],\n"
            + "        'tokenizer' : { 'name':'whitespace' },\n"
            + "        'filters' : [{ 'name':'asciiFolding' }]\n"
            + "    }\n"
            + "}}";

    String response = restTestHarness.post("/schema", json(addFieldTypeAnalyzer));
    Map map = (Map) fromJSONString(response);
    assertNull(response, map.get("error"));
    map = getObj(harness, "myNewTextField", "fieldTypes");
    assertNotNull("'myNewTextField' field type does not exist in the schema", map);

    // add-field
    String payload =
        "{\n"
            + "    'add-field' : {\n"
            + "                 'name':'"
            + newFieldName
            + "',\n"
            + "                 'type':'myNewTextField',\n"
            + "                 'stored':true,\n"
            + "                 'indexed':true\n"
            + "                 }\n"
            + "    }";

    response = harness.post("/schema", json(payload));

    map = (Map) fromJSONString(response);
    assertNull(response, map.get("error"));

    Map m = getObj(harness, newFieldName, "fields");
    assertNotNull("'" + newFieldName + "' field does not exist in the schema", m);

    // add copy-field with explicit source and destination
    List l = getSourceCopyFields(harness, "bleh_s");
    assertTrue("'bleh_s' copyField rule exists in the schema", l.isEmpty());

    payload =
        """
            {
              "add-copy-field": {
                "source": "bleh_s",
                "dest": "%s"
              }
            }""";
    payload = String.format(Locale.ROOT, payload, newFieldName);
    response = harness.post("/schema", json(payload));

    map = (Map) fromJSONString(response);
    assertNull(response, map.get("error"));

    l = getSourceCopyFields(harness, "bleh_s");
    assertFalse("'bleh_s' copyField rule doesn't exist", l.isEmpty());
    assertEquals("bleh_s", ((Map) l.get(0)).get("source"));
    assertEquals(newFieldName, ((Map) l.get(0)).get("dest"));

    // replace-field-type
    String replaceFieldTypeAnalyzer =
        "{\n"
            + "'replace-field-type' : {"
            + "    'name' : 'myNewTextField',\n"
            + "    'class':'solr.TextField',\n"
            + "    'analyzer' : {\n"
            + "        'tokenizer' : { 'name':'whitespace' },\n"
            + "        'filters' : [{ 'name':'asciiFolding' }]\n"
            + "    }\n"
            + "}}";

    response = restTestHarness.post("/schema", json(replaceFieldTypeAnalyzer));
    map = (Map) fromJSONString(response);
    assertNull(response, map.get("error"));

    map = getObj(restTestHarness, "myNewTextField", "fieldTypes");
    assertNotNull(map);
    Map analyzer = (Map) map.get("analyzer");
    assertNull("'myNewTextField' shouldn't contain charFilters", analyzer.get("charFilters"));

    l = getSourceCopyFields(harness, "bleh_s");
    assertFalse("'bleh_s' copyField rule doesn't exist", l.isEmpty());
    assertEquals("bleh_s", ((Map) l.get(0)).get("source"));
    assertEquals(newFieldName, ((Map) l.get(0)).get("dest"));

    // with replace-field
    String replaceField = "{'replace-field' : {'name':'" + newFieldName + "', 'type':'string'}}";
    response = harness.post("/schema", json(replaceField));
    map = (Map) fromJSONString(response);
    assertNull(map.get("error"));

    l = getSourceCopyFields(harness, "bleh_s");
    assertFalse("'bleh_s' copyField rule doesn't exist", l.isEmpty());
    assertEquals("bleh_s", ((Map) l.get(0)).get("source"));
    assertEquals(newFieldName, ((Map) l.get(0)).get("dest"));
  }

  @SuppressWarnings({"unchecked", "rawtypes"})
  public void testDeleteAndReplace() throws Exception {
    RestTestHarness harness = restTestHarness;

    Map map = getObj(harness, "NewField1", "fields");
    assertNull("Field 'NewField1' already exists in the schema", map);

    map = getObj(harness, "NewField2", "fields");
    assertNull("Field 'NewField2' already exists in the schema", map);

    map = getObj(harness, "NewFieldType", "fieldTypes");
    assertNull("'NewFieldType' field type already exists in the schema", map);

    List list = getSourceCopyFields(harness, "NewField1");
    assertEquals(
        "There is already a copy field with source 'NewField1' in the schema", 0, list.size());

    map = getObj(harness, "NewDynamicField1*", "dynamicFields");
    assertNull("Dynamic field 'NewDynamicField1*' already exists in the schema", map);

    map = getObj(harness, "NewDynamicField2*", "dynamicFields");
    assertNull("Dynamic field 'NewDynamicField2*' already exists in the schema", map);

    String cmds =
        "{\n"
            + "     'add-field-type': {   'name':'NewFieldType',     'class':'solr.StrField'                    },\n"
            + "          'add-field': [{  'name':'NewField1',         'type':'NewFieldType'                    },\n"
            + "                        {  'name':'NewField2',         'type':'NewFieldType'                    },\n"
            + "                        {  'name':'NewField3',         'type':'NewFieldType'                    },\n"
            + "                        {  'name':'NewField4',         'type':'NewFieldType'                    }],\n"
            + "  'add-dynamic-field': [{  'name':'NewDynamicField1*', 'type':'NewFieldType'                    },\n"
            + "                        {  'name':'NewDynamicField2*', 'type':'NewFieldType'                    },\n"
            + "                        {  'name':'NewDynamicField3*', 'type':'NewFieldType'                    }],\n"
            + "     'add-copy-field': [{'source':'NewField1',         'dest':['NewField2', 'NewDynamicField1A']},\n"
            + "                        {'source':'NewDynamicField1*', 'dest':'NewField2'                       },\n"
            + "                        {'source':'NewDynamicField2*', 'dest':'NewField2'                       },\n"
            + "                        {'source':'NewDynamicField3*', 'dest':'NewField3'                       },\n"
            + "                        {'source':'NewField4',         'dest':'NewField3'                       },\n"
            + "                        {'source':'NewField4',         'dest':'NewField2', maxChars: 100        },\n"
            + "                        {'source':'NewField4',         'dest':['NewField1'], maxChars: 3333     }]\n"
            + "}\n";

    String response = harness.post("/schema", json(cmds));

    map = (Map) fromJSONString(response);
    assertNull(response, map.get("error"));

    map = getObj(harness, "NewFieldType", "fieldTypes");
    assertNotNull("'NewFieldType' is not in the schema", map);

    map = getObj(harness, "NewField1", "fields");
    assertNotNull("Field 'NewField1' is not in the schema", map);

    map = getObj(harness, "NewField2", "fields");
    assertNotNull("Field 'NewField2' is not in the schema", map);

    map = getObj(harness, "NewField3", "fields");
    assertNotNull("Field 'NewField3' is not in the schema", map);

    map = getObj(harness, "NewField4", "fields");
    assertNotNull("Field 'NewField4' is not in the schema", map);

    list = getSourceCopyFields(harness, "NewField1");
    Set set = new HashSet();
    for (Object obj : list) {
      set.add(((Map) obj).get("dest"));
    }
    assertEquals(2, list.size());
    assertTrue(set.contains("NewField2"));
    assertTrue(set.contains("NewDynamicField1A"));

    list = getSourceCopyFields(harness, "NewDynamicField1*");
    assertEquals(1, list.size());
    assertEquals("NewField2", ((Map) list.get(0)).get("dest"));

    list = getSourceCopyFields(harness, "NewDynamicField2*");
    assertEquals(1, list.size());
    assertEquals("NewField2", ((Map) list.get(0)).get("dest"));

    list = getSourceCopyFields(harness, "NewDynamicField3*");
    assertEquals(1, list.size());
    assertEquals("NewField3", ((Map) list.get(0)).get("dest"));

    list = getSourceCopyFields(harness, "NewField4");
    assertEquals(3, list.size());
    map.clear();
    for (Object obj : list) {
      map.put(((Map) obj).get("dest"), ((Map) obj).get("maxChars"));
    }
    assertTrue(map.containsKey("NewField1"));
    assertEquals(3333L, map.get("NewField1"));
    assertTrue(map.containsKey("NewField2"));
    assertEquals(100L, map.get("NewField2"));
    assertTrue(map.containsKey("NewField3"));
    assertNull(map.get("NewField3"));

    cmds = "{'delete-field-type' : {'name':'NewFieldType'}}";
    response = harness.post("/schema", json(cmds));
    map = (Map) fromJSONString(response);
    Object errors = map.get("error");
    assertNotNull(errors);
    assertTrue(
        errors.toString().contains("Can't delete 'NewFieldType' because it's the field type of "));

    cmds = "{'delete-field' : {'name':'NewField1'}}";
    response = harness.post("/schema", json(cmds));
    map = (Map) fromJSONString(response);
    errors = map.get("error");
    assertNotNull(errors);
    assertTrue(
        errors
            .toString()
            .contains(
                "Can't delete field 'NewField1' because it's referred to by at least one copy field directive"));

    cmds = "{'delete-field' : {'name':'NewField2'}}";
    response = harness.post("/schema", json(cmds));
    map = (Map) fromJSONString(response);
    errors = map.get("error");
    assertNotNull(errors);
    assertTrue(
        errors
            .toString()
            .contains(
                "Can't delete field 'NewField2' because it's referred to by at least one copy field directive"));

    cmds = "{'replace-field' : {'name':'NewField1', 'type':'string'}}";
    response = harness.post("/schema", json(cmds));
    map = (Map) fromJSONString(response);
    assertNull(map.get("error"));
    // Make sure the copy field directives with source NewField1 are preserved
    list = getSourceCopyFields(harness, "NewField1");
    set = new HashSet();
    for (Object obj : list) {
      set.add(((Map) obj).get("dest"));
    }
    assertEquals(2, list.size());
    assertTrue(set.contains("NewField2"));
    assertTrue(set.contains("NewDynamicField1A"));

    cmds = "{'delete-dynamic-field' : {'name':'NewDynamicField1*'}}";
    response = harness.post("/schema", json(cmds));
    map = (Map) fromJSONString(response);
    errors = map.get("error");
    assertNotNull(errors);
    assertTrue(
        errors
            .toString()
            .contains(
                "copyField dest :'NewDynamicField1A' is not an explicit field and doesn't match a dynamicField."));

    cmds = "{'replace-field' : {'name':'NewField2', 'type':'string'}}";
    response = harness.post("/schema", json(cmds));
    map = (Map) fromJSONString(response);
    errors = map.get("error");
    assertNull(errors);
    // Make sure the copy field directives with destination NewField2 are preserved
    list = getDestCopyFields(harness, "NewField2");
    set = new HashSet();
    for (Object obj : list) {
      set.add(((Map) obj).get("source"));
    }
    assertEquals(4, list.size());
    assertTrue(set.contains("NewField1"));
    assertTrue(set.contains("NewField4"));
    assertTrue(set.contains("NewDynamicField1*"));
    assertTrue(set.contains("NewDynamicField2*"));

    cmds = "{'replace-dynamic-field' : {'name':'NewDynamicField2*', 'type':'string'}}";
    response = harness.post("/schema", json(cmds));
    map = (Map) fromJSONString(response);
    errors = map.get("error");
    assertNull(errors);
    // Make sure the copy field directives with source NewDynamicField2* are preserved
    list = getSourceCopyFields(harness, "NewDynamicField2*");
    assertEquals(1, list.size());
    assertEquals("NewField2", ((Map) list.get(0)).get("dest"));

    cmds = "{'replace-dynamic-field' : {'name':'NewDynamicField1*', 'type':'string'}}";
    response = harness.post("/schema", json(cmds));
    map = (Map) fromJSONString(response);
    errors = map.get("error");
    assertNull(errors);
    // Make sure the copy field directives with destinations matching NewDynamicField1* are
    // preserved
    list = getDestCopyFields(harness, "NewDynamicField1A");
    assertEquals(1, list.size());
    assertEquals("NewField1", ((Map) list.get(0)).get("source"));

    cmds = "{'replace-field-type': {'name':'NewFieldType', 'class':'solr.BinaryField'}}";
    response = harness.post("/schema", json(cmds));
    map = (Map) fromJSONString(response);
    assertNull(map.get("error"));
    // Make sure the copy field directives with sources and destinations of type NewFieldType are
    // preserved
    list = getDestCopyFields(harness, "NewField3");
    assertEquals(2, list.size());
    set = new HashSet();
    for (Object obj : list) {
      set.add(((Map) obj).get("source"));
    }
    assertTrue(set.contains("NewField4"));
    assertTrue(set.contains("NewDynamicField3*"));

    cmds =
        "{\n"
            + "  'delete-copy-field': [{'source':'NewField1',         'dest':['NewField2', 'NewDynamicField1A']     },\n"
            + "                        {'source':'NewDynamicField1*', 'dest':'NewField2'                            },\n"
            + "                        {'source':'NewDynamicField2*', 'dest':'NewField2'                            },\n"
            + "                        {'source':'NewDynamicField3*', 'dest':'NewField3'                            },\n"
            + "                        {'source':'NewField4',         'dest':['NewField1', 'NewField2', 'NewField3']}]\n"
            + "}\n";
    response = harness.post("/schema", json(cmds));
    map = (Map) fromJSONString(response);
    assertNull(map.get("error"));
    list = getSourceCopyFields(harness, "NewField1");
    assertEquals(0, list.size());
    list = getSourceCopyFields(harness, "NewDynamicField1*");
    assertEquals(0, list.size());
    list = getSourceCopyFields(harness, "NewDynamicField2*");
    assertEquals(0, list.size());
    list = getSourceCopyFields(harness, "NewDynamicField3*");
    assertEquals(0, list.size());
    list = getSourceCopyFields(harness, "NewField4");
    assertEquals(0, list.size());

    cmds =
        "{'delete-field': [{'name':'NewField1'},{'name':'NewField2'},{'name':'NewField3'},{'name':'NewField4'}]}";
    response = harness.post("/schema", json(cmds));
    map = (Map) fromJSONString(response);
    assertNull(map.get("error"));

    cmds =
        "{'delete-dynamic-field': [{'name':'NewDynamicField1*'},"
            + "                             {'name':'NewDynamicField2*'},\n"
            + "                             {'name':'NewDynamicField3*'}]\n"
            + "}\n";
    response = harness.post("/schema", json(cmds));
    map = (Map) fromJSONString(response);
    assertNull(map.get("error"));

    cmds = "{'delete-field-type':{'name':'NewFieldType'}}";
    response = harness.post("/schema", json(cmds));
    map = (Map) fromJSONString(response);
    assertNull(map.get("error"));
  }

  public void testSortableTextFieldWithAnalyzer() throws Exception {
    String fieldTypeName = "sort_text_type";
    String fieldName = "sort_text";
    String payload =
        "{\n"
            + "  'add-field-type' : {"
            + "    'name' : '"
            + fieldTypeName
            + "',\n"
            + "    'stored':true,\n"
            + "    'indexed':true\n"
            + "    'maxCharsForDocValues':6\n"
            + "    'class':'solr.SortableTextField',\n"
            + "    'analyzer' : {'tokenizer':{'class':'solr.WhitespaceTokenizerFactory'}},\n"
            + "  },\n"
            + "  'add-field' : {\n"
            + "    'name':'"
            + fieldName
            + "',\n"
            + "    'type': '"
            + fieldTypeName
            + "',\n"
            + "  }\n"
            + "}\n";

    String response = restTestHarness.post("/schema", json(payload));

    @SuppressWarnings({"rawtypes"})
    Map map = (Map) fromJSONString(response);
    assertNull(response, map.get("errors"));

    @SuppressWarnings({"rawtypes"})
    Map fields = getObj(restTestHarness, fieldName, "fields");
    assertNotNull("field " + fieldName + " not created", fields);

    assertEquals(
        0,
        getSolrClient()
            .add(
                Arrays.asList(
                    sdoc("id", "1", fieldName, "xxx aaa"),
                    sdoc("id", "2", fieldName, "xxx bbb aaa"),
                    sdoc("id", "3", fieldName, "xxx bbb zzz")))
            .getStatus());

    assertEquals(0, getSolrClient().commit().getStatus());
    {
      SolrDocumentList docs =
          getSolrClient()
              .query(params("q", fieldName + ":xxx", "sort", fieldName + " asc, id desc"))
              .getResults();

      assertEquals(3L, docs.getNumFound());
      assertEquals(3L, docs.size());
      assertEquals("1", docs.get(0).getFieldValue("id"));
      assertEquals("3", docs.get(1).getFieldValue("id"));
      assertEquals("2", docs.get(2).getFieldValue("id"));
    }
    {
      SolrDocumentList docs =
          getSolrClient()
              .query(params("q", fieldName + ":xxx", "sort", fieldName + " desc, id asc"))
              .getResults();

      assertEquals(3L, docs.getNumFound());
      assertEquals(3L, docs.size());
      assertEquals("2", docs.get(0).getFieldValue("id"));
      assertEquals("3", docs.get(1).getFieldValue("id"));
      assertEquals("1", docs.get(2).getFieldValue("id"));
    }
  }

  @Test
  public void testAddNewFieldAndQuery() throws Exception {
    getSolrClient().add(Arrays.asList(sdoc("id", "1", "term_s", "tux")));

    getSolrClient().commit(true, true);
    Map<String, Object> attrs = new HashMap<>();
    attrs.put("name", "newstringtestfield");
    attrs.put("type", "string");

    new SchemaRequest.AddField(attrs).process(getSolrClient());

    SolrQuery query = new SolrQuery("*:*");
    query.addFacetField("newstringtestfield");
    int size = getSolrClient().query(query).getResults().size();
    assertEquals(1, size);
  }

  @Test
  public void testAdditiveChangesDoNotReloadCore() throws Exception {
    getSolrClient().add(Arrays.asList(sdoc("id", "1", "term_s", "tux")));
    getSolrClient().commit(true, true);
    UUID coreIdBefore = coreUniqueId();

    new SchemaRequest.AddField(Map.of("name", "live_field", "type", "string"))
        .process(getSolrClient());
    new SchemaRequest.AddDynamicField(Map.of("name", "*_live", "type", "string"))
        .process(getSolrClient());
    new SchemaRequest.AddCopyField("live_field", List.of("copy_live")).process(getSolrClient());

    assertEquals(coreIdBefore, coreUniqueId());
    try (SolrCore core = solrTestRule.getCoreContainer().getCore("collection1")) {
      IndexSchema latest = core.getLatestSchema();
      assertNotNull(latest.getFieldOrNull("live_field"));
      assertNotNull(latest.getFieldOrNull("color_live"));
      assertEquals(1, latest.getCopyFieldsList("live_field").size());
      assertSame(latest, core.withSearcher(s -> s.getSchema()));
    }

    SolrQuery query = new SolrQuery("*:*");
    query.addFacetField("live_field");
    query.addFacetField("color_live");
    assertEquals(1, getSolrClient().query(query).getResults().getNumFound());
  }

  @Test
  public void testMixedCommandsStillReloadCore() throws Exception {
    UUID coreIdBefore = coreUniqueId();
    assertJPost(
        "/schema",
        "{\n"
            + "  'add-field-type':{'name':'mixed_type','class':'solr.StrField'},\n"
            + "  'add-field':{'name':'mixed_field','type':'mixed_type'}\n"
            + "}",
        "/responseHeader/status==0");
    assertNotEquals(coreIdBefore, coreUniqueId());
  }

  @Test
  public void testEmptyRequestDoesNotReloadCore() throws Exception {
    UUID coreIdBefore = coreUniqueId();
    assertJPost("/schema", "{}", "/responseHeader/status==0");
    assertEquals(coreIdBefore, coreUniqueId());
  }

  private static UUID coreUniqueId() {
    try (SolrCore core = solrTestRule.getCoreContainer().getCore("collection1")) {
      return core.uniqueId;
    }
  }

  @Test
  public void testDateRangeFieldDefaults() throws Exception {
    try (LogListener listener = LogListener.warn(AbstractSpatialPrefixTreeFieldType.class)) {
      // Add a default date range field and verify success
      assertJPost(
          "/schema",
          "{\n"
              + "  \"add-field-type\":{\n"
              + "     \"name\":\"dr-field1\",\n"
              + "     \"class\":\"solr.DateRangeField\"}\n"
              + "}",
          "/responseHeader/status==0");
      assertJQ(
          "/schema/fieldtypes/dr-field1",
          "fieldType=={\n"
              + "    \"name\":\"dr-field1\",\n"
              + "    \"class\":\"solr.DateRangeField\"\n"
              + "}");

      assertEquals(0, listener.getCount());

      // Add a date range field with redundant invariants
      assertJPost(
          "/schema",
          "{\n"
              + "  \"add-field-type\":{\n"
              + "     \"name\":\"dr-redundant\",\n"
              + "     \"omitNorms\":\"true\",\n"
              + "     \"termOffsets\":\"false\",\n"
              + "     \"class\":\"solr.DateRangeField\"}\n"
              + "}",
          "/responseHeader/status==0");

      assertEquals(2, listener.getCount());
      assertThat(listener.pollMessage(), containsString("hardcoded behavior is omitNorms=true"));
      assertThat(listener.pollMessage(), containsString("hardcoded behavior is termOffsets=false"));

      // Add a date range field with violated invariants
      assertJPost(
          "/schema",
          "{\n"
              + "  \"add-field-type\":{\n"
              + "     \"name\":\"dr-invalid\",\n"
              + "     \"omitNorms\":\"false\",\n"
              + "     \"termOffsets\":\"true\",\n"
              + "     \"class\":\"solr.DateRangeField\"}\n"
              + "}",
          "/responseHeader/status==400");

      // could assert no more listener events but listener's close() gives us a better error message
    }
  }

  public void testSimilarityParser() throws Exception {
    RestTestHarness harness = restTestHarness;

    final float k1 = 2.25f;
    final float b = 0.33f;

    String fieldTypeName = "MySimilarityField";
    String fieldName = "similarityTestField";
    String payload =
        "{\n"
            + "  'add-field-type' : {"
            + "    'name' : '"
            + fieldTypeName
            + "',\n"
            + "    'class':'solr.TextField',\n"
            + "    'analyzer' : {'tokenizer':{'class':'solr.WhitespaceTokenizerFactory'}},\n"
            + "    'similarity' : {'class':'org.apache.solr.search.similarities.BM25SimilarityFactory', 'k1':"
            + k1
            + ", 'b':"
            + b
            + " }\n"
            + "  },\n"
            + "  'add-field' : {\n"
            + "    'name':'"
            + fieldName
            + "',\n"
            + "    'type': 'MySimilarityField',\n"
            + "    'stored':true,\n"
            + "    'indexed':true\n"
            + "  }\n"
            + "}\n";

    String response = harness.post("/schema", json(payload));

    @SuppressWarnings({"rawtypes"})
    Map map = (Map) fromJSONString(response);
    assertNull(response, map.get("error"));

    @SuppressWarnings({"rawtypes"})
    Map fields = getObj(harness, fieldName, "fields");
    assertNotNull("field " + fieldName + " not created", fields);

    assertFieldSimilarity(
        fieldName,
        BM25Similarity.class,
        sim -> assertEquals("Unexpected k1", k1, sim.getK1(), .001),
        sim -> assertEquals("Unexpected b", b, sim.getB(), .001));

    final String independenceMeasure = "Saturated";
    final boolean discountOverlaps = false;
    payload =
        "{\n"
            + "  'replace-field-type' : {"
            + "    'name' : '"
            + fieldTypeName
            + "',\n"
            + "    'class':'solr.TextField',\n"
            + "    'analyzer' : {'tokenizer':{'class':'solr.WhitespaceTokenizerFactory'}},\n"
            + "    'similarity' : {\n"
            + "      'class':'org.apache.solr.search.similarities.DFISimilarityFactory',\n"
            + "      'independenceMeasure':'"
            + independenceMeasure
            + "',\n"
            + "      'discountOverlaps':"
            + discountOverlaps
            + "\n"
            + "     }\n"
            + "  }\n"
            + "}\n";

    response = harness.post("/schema", json(payload));

    map = (Map) fromJSONString(response);
    assertNull(response, map.get("error"));
    fields = getObj(harness, fieldName, "fields");
    assertNotNull("field " + fieldName + " not created", fields);

    assertFieldSimilarity(
        fieldName,
        DFISimilarity.class,
        sim ->
            assertEquals(
                "Unexpected independenceMeasure",
                independenceMeasure,
                sim.getIndependence().toString()),
        sim ->
            assertEquals(
                "Unexpected discountedOverlaps", discountOverlaps, sim.getDiscountOverlaps()));
  }

  @SuppressWarnings({"rawtypes"})
  public static Map getObj(RestTestHarness restHarness, String fld, String key) throws Exception {
    Map map = getRespMap(restHarness);
    List l = (List) ((Map) map.get("schema")).get(key);
    for (Object o : l) {
      @SuppressWarnings({"rawtypes"})
      Map m = (Map) o;
      if (fld.equals(m.get("name"))) return m;
    }
    return null;
  }

  @SuppressWarnings({"rawtypes"})
  public static Map getRespMap(RestTestHarness restHarness) throws Exception {
    return getAsMap("/schema", restHarness);
  }

  @SuppressWarnings({"rawtypes"})
  public static Map getAsMap(String uri, RestTestHarness restHarness) throws Exception {
    String response = restHarness.query(uri);
    return (Map) fromJSONString(response);
  }

  @SuppressWarnings({"unchecked", "rawtypes"})
  public static List getSourceCopyFields(RestTestHarness harness, String src) throws Exception {
    Map map = getRespMap(harness);
    List l = (List) ((Map) map.get("schema")).get("copyFields");
    List result = new ArrayList();
    for (Object o : l) {
      Map m = (Map) o;
      if (src.equals(m.get("source"))) result.add(m);
    }
    return result;
  }

  @SuppressWarnings({"unchecked", "rawtypes"})
  public static List getDestCopyFields(RestTestHarness harness, String dest) throws Exception {
    Map map = getRespMap(harness);
    List l = (List) ((Map) map.get("schema")).get("copyFields");
    List result = new ArrayList();
    for (Object o : l) {
      Map m = (Map) o;
      if (dest.equals(m.get("dest"))) result.add(m);
    }
    return result;
  }

  /**
   * whitebox checks the Similarity for the specified field according to {@link
   * SolrCore#getLatestSchema}
   *
   * <p>Executes each of the specified Similarity-accepting validators.
   */
  @SafeVarargs
  @SuppressWarnings({"unchecked", "varargs"})
  private static <T extends Similarity> void assertFieldSimilarity(
      String fieldname, Class<T> expected, Consumer<T>... validators) {
    CoreContainer cc = solrTestRule.getCoreContainer();
    try (SolrCore core = cc.getCore("collection1")) {
      SimilarityFactory simfac = core.getLatestSchema().getSimilarityFactory();
      assertNotNull(simfac);
      assertTrue(
          "test only works with SchemaSimilarityFactory",
          simfac instanceof SchemaSimilarityFactory);

      Similarity mainSim = core.getLatestSchema().getSimilarity();
      assertNotNull(mainSim);

      // check simfac vs sim in use - also verify inform called on simfac, otherwise exception
      assertEquals(mainSim, simfac.getSimilarity());

      assertTrue(
          "test only works with PerFieldSimilarityWrapper, SchemaSimilarityFactory redefined?",
          mainSim instanceof PerFieldSimilarityWrapper);
      Similarity fieldSim = ((PerFieldSimilarityWrapper) mainSim).get(fieldname);
      assertEquals("wrong sim for field=" + fieldname, expected, fieldSim.getClass());
      Arrays.asList(validators).forEach(v -> v.accept((T) fieldSim));
    }
  }
}
