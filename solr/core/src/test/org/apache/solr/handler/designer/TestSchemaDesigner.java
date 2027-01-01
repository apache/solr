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

package org.apache.solr.handler.designer;

import static org.apache.solr.common.params.CommonParams.JSON_MIME;
import static org.apache.solr.handler.admin.ConfigSetsHandler.DEFAULT_CONFIGSET_NAME;
import static org.apache.solr.handler.designer.SchemaDesigner.getMutableId;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.solr.client.api.model.FlexibleSolrJerseyResponse;
import org.apache.solr.client.api.model.ListCollectionsResponse;
import org.apache.solr.client.api.model.SchemaDesignerAddRequestBody;
import org.apache.solr.client.api.model.SchemaDesignerAddResponse;
import org.apache.solr.client.api.model.SchemaDesignerFileContentsResponse;
import org.apache.solr.client.api.model.SchemaDesignerInfoResponse;
import org.apache.solr.client.api.model.SchemaDesignerResponse;
import org.apache.solr.client.api.model.SchemaDesignerSchemaDiffResponse;
import org.apache.solr.client.api.model.SchemaDesignerUpdateRequestBody;
import org.apache.solr.client.api.model.SchemaDesignerUpdateResponse;
import org.apache.solr.client.solrj.SolrServerException;
import org.apache.solr.client.solrj.request.CollectionAdminRequest;
import org.apache.solr.client.solrj.request.SolrQuery;
import org.apache.solr.client.solrj.response.QueryResponse;
import org.apache.solr.cloud.SolrCloudTestCase;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.SolrInputDocument;
import org.apache.solr.common.cloud.SolrZkClient;
import org.apache.solr.common.params.CommonParams;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.common.util.SimpleOrderedMap;
import org.apache.solr.common.util.Utils;
import org.apache.solr.core.ConfigOverlay;
import org.apache.solr.core.CoreContainer;
import org.apache.solr.core.RequestParams;
import org.apache.solr.handler.TestSampleDocumentsLoader;
import org.apache.solr.jersey.SolrJacksonMapper;
import org.apache.solr.request.SolrQueryRequest;
import org.apache.solr.schema.ManagedIndexSchema;
import org.apache.solr.schema.SchemaField;
import org.apache.solr.schema.SchemaMetadata;
import org.apache.solr.util.ContentStream;
import org.apache.solr.util.ContentStreamBase;
import org.apache.solr.util.ExternalPaths;
import org.apache.zookeeper.KeeperException;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

public class TestSchemaDesigner extends SolrCloudTestCase implements SchemaDesignerConstants {

  private CoreContainer cc;
  private SchemaDesigner schemaDesigner;
  private SchemaDesignerConfigSetHelper helper;
  private SolrQueryRequest mockReq;

  @BeforeClass
  public static void createCluster() throws Exception {
    System.setProperty("managed.schema.mutable", "true");
    configureCluster(1)
        .addConfig(DEFAULT_CONFIGSET_NAME, ExternalPaths.DEFAULT_CONFIGSET)
        .configure();
  }

  @AfterClass
  public static void tearDownCluster() throws Exception {
    if (cluster != null && cluster.getSolrClient() != null) {
      cluster.deleteAllCollections();
      cluster.deleteAllConfigSets();
    }
  }

  @Before
  public void setupTest() {
    assumeWorkingMockito();
    assertNotNull(cluster);
    cc = cluster.getJettySolrRunner(0).getCoreContainer();
    assertNotNull(cc);
    mockReq = mock(SolrQueryRequest.class);
    schemaDesigner =
        new SchemaDesigner(
            cc,
            SchemaDesigner.newSchemaSuggester(),
            SchemaDesigner.newSampleDocumentsLoader(),
            mockReq);
    helper = new SchemaDesignerConfigSetHelper(cc, SchemaDesigner.newSchemaSuggester());
  }

  // indexedVersion lives in ZK now, so invalidate it by deleting the znode directly.
  private void invalidateIndexedVersionCache(String mutableId) throws Exception {
    SolrZkClient zkClient = cc.getZkController().getZkClient();
    String path = SchemaDesigner.getConfigSetZkPath(mutableId, INDEXED_VERSION_ZNODE);
    try {
      zkClient.delete(path, -1);
    } catch (KeeperException.NoNodeException ignored) {
      // already gone, nothing to do
    }
  }

  public void testTSV() throws Exception {
    String configSet = "testTSV";

    ModifiableSolrParams reqParams = new ModifiableSolrParams();
    reqParams.set(CONFIG_SET_PARAM, configSet);
    reqParams.set(LANGUAGES_PARAM, "en");
    reqParams.set(ENABLE_DYNAMIC_FIELDS_PARAM, false);
    when(mockReq.getParams()).thenReturn(reqParams);

    String tsv = "id\tcol1\tcol2\n1\tfoo\tbar\n2\tbaz\tbah\n";

    // POST some sample TSV docs
    ContentStream stream = new ContentStreamBase.StringStream(tsv, "text/csv");
    when(mockReq.getContentStreams()).thenReturn(List.of(stream));

    // POST /schema-designer/analyze
    SchemaDesignerResponse response =
        schemaDesigner.analyze(configSet, null, null, null, List.of("en"), false, null, null);
    assertNotNull(response.configSet);
    assertNotNull(response.schemaVersion);
    assertEquals(Integer.valueOf(2), response.numDocs);
    // new designs start without nested docs even though _default has the nested docs fields
    assertFalse(response.enableNestedDocs);
    assertFalse(
        schemaDesigner.loadLatestSchema(getMutableId(configSet)).hasExplicitField("_root_"));

    reqParams.clear();
    reqParams.set(CONFIG_SET_PARAM, configSet);
    when(mockReq.getContentStreams()).thenReturn(null);
    schemaDesigner.cleanupTempSchema(configSet);

    String mutableId = getMutableId(configSet);
    assertFalse(cc.getZkController().getClusterState().hasCollection(mutableId));
    SolrZkClient zkClient = cc.getZkController().getZkClient();
    assertFalse(zkClient.exists("/configs/" + mutableId));
  }

  @Test
  public void testDesignerWithoutMultilingualConfigSet() throws Exception {
    // simulate the slim distribution: no _multilingual in ZooKeeper nor bundled on disk
    var service = cc.getConfigSetService();
    if (service.checkConfigExists(MULTILINGUAL_CONFIGSET_NAME)) {
      service.deleteConfig(MULTILINGUAL_CONFIGSET_NAME);
    }
    String installDir = System.getProperty("solr.install.dir");
    System.setProperty("solr.install.dir", createTempDir().toString());
    try {
      assertTrue(availableLanguages().isEmpty());
      assertFalse(service.checkConfigExists(MULTILINGUAL_CONFIGSET_NAME));
      String configSet = "slimDistributionDesign";
      SchemaDesignerResponse response = schemaDesigner.prepNewSchema(configSet, null);
      assertNotNull(response.schemaVersion);
      var helper = new SchemaDesignerConfigSetHelper(cc, SchemaDesigner.newSchemaSuggester());
      String mutableId = getMutableId(configSet);
      var schema =
          helper.syncLanguageSpecificObjectsAndFiles(
              mutableId,
              helper.loadLatestSchema(mutableId),
              List.of(),
              true,
              DEFAULT_CONFIGSET_NAME);
      schema = helper.removeDynamicFields(schema);
      schema = helper.restoreDynamicFields(mutableId, schema, List.of(), DEFAULT_CONFIGSET_NAME);
      assertNotNull(schema.getFieldTypeByName("text_general"));
      assertNotNull(schema.getFieldOrNull("*_txt"));
      assertNull(schema.getFieldTypeByName("text_fr"));
    } finally {
      System.setProperty("solr.install.dir", installDir);
    }
  }

  @Test
  public void testAvailableLanguagesFollowMultilingualSchema() throws Exception {
    Map<String, String> languages = availableLanguages();
    assertEquals("English", languages.get("en"));
    assertEquals("Czech", languages.get("cs"));
    assertFalse(languages.containsKey("cz"));
    assertEquals("Persian", languages.get("fa"));
    assertEquals("CJK bigram", languages.get("cjk"));
    assertTrue(languages.containsKey("fr"));
    assertFalse(languages.containsKey("general"));
    assertFalse(languages.containsKey("ws"));
    assertFalse(languages.containsKey("en_splitting"));
    var names = List.copyOf(languages.values());
    assertEquals(names.stream().sorted().toList(), names);

    var service = cc.getConfigSetService();
    byte[] original =
        service.downloadFileFromConfig(MULTILINGUAL_CONFIGSET_NAME, "managed-schema.xml");
    try {
      var helper = new SchemaDesignerConfigSetHelper(cc, SchemaDesigner.newSchemaSuggester());
      var schema = helper.loadLatestSchema(MULTILINGUAL_CONFIGSET_NAME);
      schema = schema.deleteDynamicFields(List.of("*_txt_fr"));
      schema = schema.deleteFieldTypes(List.of("text_fr"));
      var ukrainian =
          schema.newFieldType(
              "text_uk",
              "solr.TextField",
              Map.of(
                  "name", "text_uk",
                  "class", "solr.TextField",
                  "analyzer", Map.of("tokenizer", Map.of("name", "standard"))));
      schema = schema.addFieldTypes(List.of(ukrainian), false);
      schema.persistManagedSchema(false);

      languages = availableLanguages();
      assertEquals("Ukrainian", languages.get("uk"));
      assertFalse(languages.containsKey("fr"));
      assertEquals("English", languages.get("en"));
    } finally {
      service.uploadFileToConfig(MULTILINGUAL_CONFIGSET_NAME, "managed-schema.xml", original, true);
    }
  }

  @SuppressWarnings("unchecked")
  private Map<String, String> availableLanguages() throws Exception {
    var response =
        SolrJacksonMapper.getObjectMapper()
            .convertValue(schemaDesigner.listDesignerConfigs(), Map.class);
    var languages = (List<Map<String, String>>) response.get("availableLanguages");
    assertNotNull("Language choices must be included in the configs response", languages);
    Map<String, String> result = new LinkedHashMap<>();
    for (var language : languages) {
      result.put(language.get("code"), language.get("name"));
    }
    assertEquals("Language codes must be unique", languages.size(), result.size());
    return result;
  }

  @Test
  public void testBuiltInConfigSetsAreNotEditable() throws Exception {
    Map<String, Integer> configs = schemaDesigner.listEnabledConfigs();
    assertFalse(configs.containsKey("_default"));
    assertFalse(configs.containsKey(MULTILINGUAL_CONFIGSET_NAME));
    for (String config : List.of("_default", MULTILINGUAL_CONFIGSET_NAME)) {
      SolrException error =
          expectThrows(
              SolrException.class,
              () -> schemaDesigner.analyze(config, null, null, null, null, null, null, null));
      assertEquals(400, error.code());
    }
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testAddTechproductsProgressively() throws Exception {
    Path docsDir = ExternalPaths.SOURCE_HOME.resolve("example/exampledocs");
    assertTrue(docsDir + " not found!", Files.isDirectory(docsDir));
    List<Path> toAdd;
    try (Stream<Path> files = Files.list(docsDir)) {
      toAdd =
          files
              .filter(
                  (dir) -> {
                    String name = dir.getFileName().toString();
                    return name.endsWith(".xml")
                        || name.endsWith(".json")
                        || name.endsWith(".csv")
                        || name.endsWith(".jsonl");
                  })
              .toList();
      assertNotNull("No test data files found in " + docsDir, toAdd);
    }

    String configSet = "techproducts";

    // GET /schema-designer/{configSet}
    SchemaDesignerInfoResponse infoResponse = schemaDesigner.getInfo(configSet);
    // response should just be the default values
    Map<String, Object> expSettings =
        Map.of(
            ENABLE_DYNAMIC_FIELDS_PARAM, true,
            ENABLE_FIELD_GUESSING_PARAM, true,
            ENABLE_NESTED_DOCS_PARAM, false,
            LANGUAGES_PARAM, List.of());
    assertDesignerSettings(expSettings, infoResponse);
    int schemaVersion = infoResponse.schemaVersion;
    assertEquals(schemaVersion, -1); // shouldn't exist yet

    // Use the prep endpoint to prepare the new schema
    SchemaDesignerResponse response = schemaDesigner.prepNewSchema(configSet, null);
    assertNotNull(response.configSet);
    assertNotNull(response.schemaVersion);
    schemaVersion = response.schemaVersion;

    for (Path next : toAdd) {
      // Analyze some sample documents to refine the schema
      ModifiableSolrParams reqParams = new ModifiableSolrParams();
      reqParams.set(CONFIG_SET_PARAM, configSet);
      when(mockReq.getParams()).thenReturn(reqParams);

      // POST some sample JSON docs
      ContentStreamBase.FileStream stream = new ContentStreamBase.FileStream(next);
      stream.setContentType(
          TestSampleDocumentsLoader.guessContentTypeFromFilename(next.getFileName().toString()));
      when(mockReq.getContentStreams()).thenReturn(List.of(stream));

      // POST /schema-designer/analyze
      response =
          schemaDesigner.analyze(
              configSet, schemaVersion, null, null, List.of("en"), false, null, null);

      assertNotNull(response.configSet);
      assertNotNull(response.schemaVersion);
      assertNotNull(response.fields);
      assertNotNull(response.fieldTypes);
      assertNotNull(response.docIds);

      // capture the schema version for MVCC
      schemaVersion = response.schemaVersion;
    }

    // get info (from the temp)
    // GET /schema-designer/{configSet}
    infoResponse = schemaDesigner.getInfo(configSet);
    expSettings =
        Map.of(
            ENABLE_DYNAMIC_FIELDS_PARAM, false,
            ENABLE_FIELD_GUESSING_PARAM, true,
            ENABLE_NESTED_DOCS_PARAM, false,
            LANGUAGES_PARAM, List.of("en"),
            COPY_FROM_PARAM, "_default");
    assertDesignerSettings(expSettings, infoResponse);

    // query to see how the schema decisions impact retrieval / ranking
    ModifiableSolrParams queryParams = new ModifiableSolrParams();
    queryParams.set(SCHEMA_VERSION_PARAM, String.valueOf(schemaVersion));
    queryParams.set(CONFIG_SET_PARAM, configSet);
    queryParams.set(CommonParams.Q, "*:*");
    when(mockReq.getParams()).thenReturn(queryParams);
    when(mockReq.getContentStreams()).thenReturn(null);

    // GET /schema-designer/query
    FlexibleSolrJerseyResponse queryResp = schemaDesigner.query(configSet);
    assertNotNull(queryResp.unknownProperties().get("responseHeader"));
    @SuppressWarnings("unchecked")
    Map<String, Object> queryResponse =
        (Map<String, Object>) queryResp.unknownProperties().get("response");
    assertNotNull("response object must be a map with numFound/docs", queryResponse);
    assertEquals(47L, queryResponse.get("numFound"));
    @SuppressWarnings("unchecked")
    List<Object> queryDocs = (List<Object>) queryResponse.get("docs");
    assertNotNull("response.docs must be a list", queryDocs);
    assertFalse("response.docs must be non-empty", queryDocs.isEmpty());

    // publish schema to a config set that can be used by real collections
    String collection = "techproducts";
    schemaDesigner.publish(configSet, schemaVersion, collection, true, 1, 1, true, true, true);
    assertNotNull(cc.getZkController().zkStateReader.getCollection(collection));

    // listCollectionsForConfig
    ListCollectionsResponse collectionsResp = schemaDesigner.listCollectionsForConfig(configSet);
    List<String> collections = collectionsResp.collections;
    assertNotNull(collections);
    assertTrue(collections.contains(collection));

    // now try to create another temp, which should fail since designer is disabled for this
    // configSet now
    try {
      schemaDesigner.prepNewSchema(configSet, null);
      fail("Prep should fail for locked schema " + configSet);
    } catch (SolrException solrExc) {
      assertEquals(SolrException.ErrorCode.BAD_REQUEST.code, solrExc.code());
    }
  }

  @Test
  public void testOpeningPublishedSchemaKeepsNestedDocsFields() throws Exception {
    String configSet = "publishedWithNestedDocs";
    cc.getConfigSetService().copyConfig(DEFAULT_CONFIGSET_NAME, configSet);
    assertTrue(helper.loadLatestSchema(configSet).hasExplicitField("_nest_path_"));

    SchemaDesignerInfoResponse info = schemaDesigner.getInfo(configSet);
    assertTrue(info.enableNestedDocs);

    // the UI sends back the setting from getInfo when it opens the schema
    when(mockReq.getContentStreams()).thenReturn(null);
    SchemaDesignerResponse response =
        schemaDesigner.analyze(
            configSet, null, null, null, List.of("es"), true, true, info.enableNestedDocs);
    assertTrue(response.enableNestedDocs);

    ManagedIndexSchema schema = helper.loadLatestSchema(getMutableId(configSet));
    assertTrue(schema.hasExplicitField("_nest_path_"));
    assertTrue(schema.hasExplicitField("_root_"));
    assertNotNull(schema.getFieldTypeByName("text_es"));
    assertNotNull(schema.getFieldTypeByName("text_general_rev"));
  }

  @Test
  public void testOpeningPublishedSchemaWithOnlyRootFieldKeepsIt() throws Exception {
    String configSet = "publishedWithRootOnly";
    cc.getConfigSetService().copyConfig(DEFAULT_CONFIGSET_NAME, configSet);
    ManagedIndexSchema published = helper.loadLatestSchema(configSet);
    published.deleteFields(List.of("_nest_path_")).persistManagedSchema(false);

    SchemaDesignerInfoResponse info = schemaDesigner.getInfo(configSet);
    assertTrue(info.enableNestedDocs);

    when(mockReq.getContentStreams()).thenReturn(null);
    schemaDesigner.analyze(configSet, null, null, null, null, true, true, info.enableNestedDocs);

    ManagedIndexSchema schema = helper.loadLatestSchema(getMutableId(configSet));
    assertTrue(schema.hasExplicitField("_root_"));
    assertFalse(schema.hasExplicitField("_nest_path_"));
  }

  @Test
  public void testDisablingDynamicFieldsKeepsThoseTheSchemaNeeds() throws Exception {
    String configSet = "techproductsNoDynamic";
    cc.getConfigSetService().uploadConfig(configSet, ExternalPaths.TECHPRODUCTS_CONFIGSET);

    when(mockReq.getContentStreams()).thenReturn(null);
    schemaDesigner.analyze(configSet, null, null, null, null, false, null, null);

    ManagedIndexSchema schema = helper.loadLatestSchema(getMutableId(configSet));
    // copyField author -> author_s, and the currency type's amountLongSuffix / codeStrSuffix
    assertNotNull(schema.getFieldOrNull("*_s"));
    assertNotNull(schema.getFieldOrNull("*_l_ns"));
    assertNotNull(schema.getFieldOrNull("*_s_ns"));
    assertNull(schema.getFieldOrNull("*_i"));
  }

  @Test
  public void testFileUpdateThatCannotLoadIsRestored() throws Exception {
    String configSet = "restoreFileOnLoadFailure";
    cc.getConfigSetService().copyConfig(DEFAULT_CONFIGSET_NAME, configSet);
    when(mockReq.getContentStreams()).thenReturn(null);
    schemaDesigner.analyze(configSet, null, null, null, null, true, true, true);
    String mutableId = getMutableId(configSet);
    byte[] synonyms = cc.getConfigSetService().downloadFileFromConfig(mutableId, "synonyms.txt");

    SchemaDesignerFileContentsResponse response =
        schemaDesigner.updateFileContents(
            configSet,
            "synonyms.txt",
            new ByteArrayInputStream("foo => \n".getBytes(StandardCharsets.UTF_8)));
    assertNotNull(response.updateFileError);
    assertTrue(response.updateFileError, response.updateFileError.contains("synonym"));
    assertEquals("foo => \n", response.fileContent);
    assertArrayEquals(
        synonyms, cc.getConfigSetService().downloadFileFromConfig(mutableId, "synonyms.txt"));

    int version = helper.getCurrentSchemaVersion(mutableId);
    SchemaDesignerResponse analyzed =
        schemaDesigner.analyze(configSet, version, null, null, List.of("en"), true, true, true);
    assertEquals(List.of("en"), analyzed.languages);
  }

  @Test
  public void testAnalyzeRollsBackChangesTheCollectionCannotLoad() throws Exception {
    String configSet = "rollbackOnLoadFailure";
    when(mockReq.getContentStreams())
        .thenReturn(List.of(new ContentStreamBase.StringStream("[{\"id\":\"1\"}]", JSON_MIME)));
    schemaDesigner.analyze(configSet, null, DEFAULT_CONFIGSET_NAME, null, null, true, true, true);
    when(mockReq.getContentStreams()).thenReturn(null);

    // text_general isn't a language type, so it survives language sync, but the Spanish stopwords
    // it now uses do not
    String mutableId = getMutableId(configSet);
    ManagedIndexSchema schema = helper.loadLatestSchema(mutableId);
    Map<String, Object> analyzer =
        Map.of(
            "tokenizer",
            Map.of("class", "solr.StandardTokenizerFactory"),
            "filters",
            List.of(Map.of("class", "solr.StopFilterFactory", "words", "lang/stopwords_es.txt")));
    schema
        .replaceFieldType(
            "text_general",
            "solr.TextField",
            Map.of("name", "text_general", "class", "solr.TextField", "analyzer", analyzer))
        .persistManagedSchema(false);
    int version = helper.getCurrentSchemaVersion(mutableId);
    // analyze re-creates the temp collection, and that fails to load the schema
    CollectionAdminRequest.deleteCollection(mutableId).process(cluster.getSolrClient());

    SolrException exc =
        expectThrows(
            SolrException.class,
            () ->
                schemaDesigner.analyze(
                    configSet, version, null, null, List.of("en"), true, true, true));
    assertTrue(exc.getMessage(), exc.getMessage().contains("Changes were not applied"));

    schema = helper.loadLatestSchema(mutableId);
    assertNotNull(schema.getFieldTypeByName("text_es"));
    assertNotNull(
        cc.getConfigSetService().downloadFileFromConfig(mutableId, "lang/stopwords_es.txt"));
    assertTrue(schemaDesigner.getInfo(configSet).languages.isEmpty());
  }

  @Test
  public void testAnalyzeMastodonLikeStatuses() throws Exception {
    // SOLR-16673: numeric ids, child objects that are null or empty in some statuses, and fields
    // that are always null, analyzed with nested docs disabled
    String configSet = "mastodonStatuses";
    String json =
        """
        [{"id":101,"spoiler_text":"","card":null,
          "application":{"id":"a1","name":"Web"},"tags":[],
          "account":{"id":"u1","username":"alice"}},
         {"id":102,"spoiler_text":"cw","card":null,"application":null,
          "tags":[{"id":"t1","tag_name":"solr"}],
          "account":{"id":"u2","username":"bob"}}]
        """;
    when(mockReq.getContentStreams())
        .thenReturn(List.of(new ContentStreamBase.StringStream(json, JSON_MIME)));

    SchemaDesignerResponse response =
        schemaDesigner.analyze(configSet, null, null, null, null, true, true, false);
    assertNull(response.updateError);
    assertEquals(List.of("101", "102"), response.docIds);
    assertTrue(response.enableNestedDocs);

    ManagedIndexSchema schema = helper.loadLatestSchema(getMutableId(configSet));
    assertNotNull(schema.getFieldOrNull("username"));
    assertNotNull(schema.getFieldOrNull("tag_name"));
    for (String notAField : List.of("application", "tags", "account", "card")) {
      assertFalse(notAField, schema.hasExplicitField(notAField));
    }
  }

  @Test
  public void testSuggestFieldsFromChildDocsAndMixedNumbers() throws Exception {
    String configSet = "childDocsAndMixedNumbers";
    String json =
        """
        [{"id":"1","rating":4.5,"cast":[{"id":"1-1","actor":"Jane"}]},
         {"id":"2","rating":3}]
        """;
    when(mockReq.getContentStreams())
        .thenReturn(List.of(new ContentStreamBase.StringStream(json, JSON_MIME)));

    SchemaDesignerResponse response =
        schemaDesigner.analyze(configSet, null, null, null, List.of("en"), true, false, true);
    assertEquals(Integer.valueOf(2), response.numDocs);

    ManagedIndexSchema schema = helper.loadLatestSchema(getMutableId(configSet));
    assertEquals("pdouble", schema.getField("rating").getType().getTypeName());
    assertNotNull(schema.getFieldOrNull("actor"));
    assertNull(schema.getFieldOrNull("cast"));
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testSuggestFilmsXml() throws Exception {
    String configSet = "films";

    Path filmsDir = ExternalPaths.SOURCE_HOME.resolve("example/films");
    assertTrue(filmsDir + " not found!", Files.isDirectory(filmsDir));
    Path filmsXml = filmsDir.resolve("films.xml");
    assertTrue("example/films/films.xml not found", Files.isRegularFile(filmsXml));

    // POST some sample XML docs
    ContentStreamBase.FileStream stream = new ContentStreamBase.FileStream(filmsXml);
    stream.setContentType("application/xml");
    ModifiableSolrParams reqParams = new ModifiableSolrParams();
    reqParams.set(CONFIG_SET_PARAM, configSet);
    when(mockReq.getParams()).thenReturn(reqParams);
    when(mockReq.getContentStreams()).thenReturn(List.of(stream));

    // POST /schema-designer/analyze
    SchemaDesignerResponse response =
        schemaDesigner.analyze(configSet, null, null, null, null, true, null, null);

    assertNotNull(response.configSet);
    assertNotNull(response.schemaVersion);
    assertNotNull(response.fields);
    assertNotNull(response.fieldTypes);
    List<String> docIds = response.docIds;
    assertNotNull(docIds);
    assertEquals(100, docIds.size()); // designer limits the doc ids to top 100

    String idField = response.uniqueKeyField;
    assertNotNull(idField);
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testBasicUserWorkflow() throws Exception {
    String configSet = "testJson";

    // Use the prep endpoint to prepare the new schema
    SchemaDesignerResponse response = schemaDesigner.prepNewSchema(configSet, null);
    assertNotNull(response.configSet);
    assertNotNull(response.schemaVersion);

    Map<String, Object> expSettings =
        Map.of(
            ENABLE_DYNAMIC_FIELDS_PARAM, true,
            ENABLE_FIELD_GUESSING_PARAM, true,
            ENABLE_NESTED_DOCS_PARAM, false,
            LANGUAGES_PARAM, List.of(),
            COPY_FROM_PARAM, "_default");
    assertDesignerSettings(expSettings, response);

    // Analyze some sample documents to refine the schema
    Path booksJson = ExternalPaths.SOURCE_HOME.resolve("example/exampledocs/books.json");
    ContentStreamBase.FileStream stream = new ContentStreamBase.FileStream(booksJson);
    stream.setContentType(JSON_MIME);
    ModifiableSolrParams reqParams = new ModifiableSolrParams();
    reqParams.set(CONFIG_SET_PARAM, configSet);
    when(mockReq.getParams()).thenReturn(reqParams);
    when(mockReq.getContentStreams()).thenReturn(List.of(stream));

    // POST /schema-designer/analyze
    response = schemaDesigner.analyze(configSet, null, null, null, null, null, null, null);

    assertNotNull(response.configSet);
    assertNotNull(response.schemaVersion);
    assertNotNull(response.fields);
    assertNotNull(response.fieldTypes);
    assertNotNull(response.docIds);
    String idField = response.uniqueKeyField;
    assertNotNull(idField);
    assertDesignerSettings(expSettings, response);

    // capture the schema version for MVCC
    int schemaVersion = response.schemaVersion;

    // load the contents of a file
    Collection<String> files = response.files;
    assertTrue(files != null && !files.isEmpty());

    String file = null;
    for (String f : files) {
      if ("solrconfig.xml".equals(f)) {
        file = f;
        break;
      }
    }
    assertNotNull("solrconfig.xml not found in files!", file);
    byte[] solrconfigBytes =
        cc.getConfigSetService().downloadFileFromConfig(getMutableId(configSet), file);
    assertNotNull(solrconfigBytes);
    String solrconfigXml = new String(solrconfigBytes, StandardCharsets.UTF_8);

    // Update solrconfig.xml
    SchemaDesignerFileContentsResponse fileContentsResponse =
        schemaDesigner.updateFileContents(
            configSet,
            file,
            new ByteArrayInputStream(solrconfigXml.getBytes(StandardCharsets.UTF_8)));
    schemaVersion = fileContentsResponse.schemaVersion;

    // this should fail b/c the updated solrconfig.xml is invalid
    fileContentsResponse =
        schemaDesigner.updateFileContents(
            configSet,
            file,
            new ByteArrayInputStream("<config/>".getBytes(StandardCharsets.UTF_8)));
    assertNotNull(fileContentsResponse.updateFileError);

    // remove dynamic fields and change the language to "en" only
    when(mockReq.getContentStreams()).thenReturn(null);
    // POST /schema-designer/analyze
    response =
        schemaDesigner.analyze(
            configSet, schemaVersion, null, null, List.of("en"), false, false, null);

    expSettings =
        Map.of(
            ENABLE_DYNAMIC_FIELDS_PARAM, false,
            ENABLE_FIELD_GUESSING_PARAM, false,
            ENABLE_NESTED_DOCS_PARAM, false,
            LANGUAGES_PARAM, List.of("en"),
            COPY_FROM_PARAM, "_default");
    assertDesignerSettings(expSettings, response);

    List<String> filesInResp = response.files;
    assertEquals(7, filesInResp.size());
    assertTrue(filesInResp.contains("lang/stopwords_en.txt"));

    schemaVersion = response.schemaVersion;

    // add the dynamic fields back and change the languages too
    response =
        schemaDesigner.analyze(
            configSet, schemaVersion, null, null, Arrays.asList("en", "fr"), true, false, null);

    expSettings =
        Map.of(
            ENABLE_DYNAMIC_FIELDS_PARAM, true,
            ENABLE_FIELD_GUESSING_PARAM, false,
            ENABLE_NESTED_DOCS_PARAM, false,
            LANGUAGES_PARAM, Arrays.asList("en", "fr"),
            COPY_FROM_PARAM, "_default");
    assertDesignerSettings(expSettings, response);

    filesInResp = response.files;
    assertEquals(9, filesInResp.size());
    assertTrue(filesInResp.contains("lang/stopwords_fr.txt"));

    schemaVersion = response.schemaVersion;

    // add back all the default languages (using "*" wildcard -> empty list)
    response =
        schemaDesigner.analyze(
            configSet, schemaVersion, null, null, List.of("*"), false, null, null);

    expSettings =
        Map.of(
            ENABLE_DYNAMIC_FIELDS_PARAM, false,
            ENABLE_FIELD_GUESSING_PARAM, false,
            ENABLE_NESTED_DOCS_PARAM, false,
            LANGUAGES_PARAM, List.of(),
            COPY_FROM_PARAM, "_default");
    assertDesignerSettings(expSettings, response);

    filesInResp = response.files;
    assertEquals(45, filesInResp.size());
    assertTrue(filesInResp.contains("lang/stopwords_fr.txt"));
    assertTrue(filesInResp.contains("lang/stopwords_en.txt"));
    assertTrue(filesInResp.contains("lang/stopwords_it.txt"));

    schemaVersion = response.schemaVersion;

    // Get the value of a sample document
    String docId = "978-0641723445";
    String fieldName = "series_t";

    // GET /schema-designer/sample
    FlexibleSolrJerseyResponse sampleResp =
        schemaDesigner.getSampleValue(configSet, fieldName, idField, docId);
    assertNotNull(sampleResp.unknownProperties().get(idField));
    assertNotNull(sampleResp.unknownProperties().get(fieldName));
    assertNotNull(sampleResp.unknownProperties().get("analysis"));

    // at this point the user would refine the schema by
    // editing suggestions for fields and adding/removing fields / field types as needed

    // add a new field
    // POST /schema-designer/{configSet}
    SchemaDesignerAddResponse addResponse =
        schemaDesigner.addSchemaObject(
            configSet, schemaVersion, loadAddBody("schema-designer/add-new-field.json"));
    assertNotNull(addResponse.field);
    schemaVersion = addResponse.schemaVersion;
    assertNotNull(addResponse.fields);

    // update an existing field
    // switch a single-valued field to a multivalued field, which triggers a full rebuild of the
    // "temp" collection
    // PUT /schema-designer/{configSet}
    SchemaDesignerUpdateResponse updateResponse =
        schemaDesigner.updateSchemaObject(
            configSet, schemaVersion, loadUpdateBody("schema-designer/update-author-field.json"));
    assertNotNull(updateResponse.field);
    schemaVersion = updateResponse.schemaVersion;

    // add a new type
    // POST /schema-designer/{configSet}
    addResponse =
        schemaDesigner.addSchemaObject(
            configSet, schemaVersion, loadAddBody("schema-designer/add-new-type.json"));
    final String expectedTypeName = "test_txt";
    assertEquals(expectedTypeName, addResponse.fieldType);
    schemaVersion = addResponse.schemaVersion;
    assertNotNull(addResponse.fieldTypes);
    @SuppressWarnings("unchecked")
    List<Map<String, Object>> fieldTypes = addResponse.fieldTypes;
    Optional<Map<String, Object>> expected =
        fieldTypes.stream().filter(m -> expectedTypeName.equals(m.get("name"))).findFirst();
    assertTrue(
        "New field type '" + expectedTypeName + "' not found in add type response!",
        expected.isPresent());

    // POST /schema-designer/update
    updateResponse =
        schemaDesigner.updateSchemaObject(
            configSet, schemaVersion, loadUpdateBody("schema-designer/update-type.json"));
    schemaVersion = updateResponse.schemaVersion;

    // query to see how the schema decisions impact retrieval / ranking
    ModifiableSolrParams queryParams = new ModifiableSolrParams();
    queryParams.set(SCHEMA_VERSION_PARAM, String.valueOf(schemaVersion));
    queryParams.set(CONFIG_SET_PARAM, configSet);
    queryParams.set(CommonParams.Q, "*:*");
    when(mockReq.getParams()).thenReturn(queryParams);
    when(mockReq.getContentStreams()).thenReturn(null);

    // GET /schema-designer/query
    FlexibleSolrJerseyResponse queryResp2 = schemaDesigner.query(configSet);
    assertNotNull(queryResp2.unknownProperties().get("responseHeader"));
    @SuppressWarnings("unchecked")
    Map<String, Object> queryResponse2 =
        (Map<String, Object>) queryResp2.unknownProperties().get("response");
    assertNotNull("response object must be a map with numFound/docs", queryResponse2);
    @SuppressWarnings("unchecked")
    List<Object> queryDocs2 = (List<Object>) queryResponse2.get("docs");
    assertEquals(4, queryDocs2.size());

    // publish schema to a config set that can be used by real collections
    String collection = "test123";
    schemaDesigner.publish(configSet, schemaVersion, collection, true, 1, 1, true, true, false);

    assertNotNull(cc.getZkController().zkStateReader.getCollection(collection));

    // listCollectionsForConfig
    ListCollectionsResponse collectionsResp2 = schemaDesigner.listCollectionsForConfig(configSet);
    List<String> collections = collectionsResp2.collections;
    assertNotNull(collections);
    assertTrue(collections.contains(collection));

    // verify temp designer objects were cleaned up during the publish operation ...
    String mutableId = getMutableId(configSet);
    assertFalse(cc.getZkController().getClusterState().hasCollection(mutableId));
    SolrZkClient zkClient = cc.getZkController().getZkClient();
    assertFalse(zkClient.exists("/configs/" + mutableId));

    SolrQuery query = new SolrQuery("*:*");
    query.setRows(0);
    QueryResponse qr = cluster.getSolrClient().query(collection, query);
    // this proves the docs were stored in the filestore too
    assertEquals(4, qr.getResults().getNumFound());
  }

  @SuppressWarnings("unchecked")
  public void testFieldUpdates() throws Exception {
    String configSet = "fieldUpdates";

    // Use the prep endpoint to prepare the new schema
    SchemaDesignerResponse response = schemaDesigner.prepNewSchema(configSet, null);
    assertNotNull(response.configSet);
    assertNotNull(response.schemaVersion);
    int schemaVersion = response.schemaVersion;

    // add our test field that we'll test various updates to
    // POST /schema-designer/{configSet}
    SchemaDesignerAddResponse addResponse =
        schemaDesigner.addSchemaObject(
            configSet, schemaVersion, loadAddBody("schema-designer/add-new-field.json"));
    assertNotNull(addResponse.field);

    final String fieldName = "keywords";

    Optional<Map<String, Object>> maybeField =
        addResponse.fields.stream().filter(m -> fieldName.equals(m.get("name"))).findFirst();
    assertTrue(maybeField.isPresent());
    Map<String, Object> field = maybeField.get();
    assertEquals(Boolean.FALSE, field.get("indexed"));
    assertEquals(Boolean.FALSE, field.get("required"));
    assertEquals(Boolean.TRUE, field.get("stored"));
    assertEquals(Boolean.TRUE, field.get("docValues"));
    assertEquals(Boolean.TRUE, field.get("useDocValuesAsStored"));
    assertEquals(Boolean.FALSE, field.get("multiValued"));
    assertEquals("string", field.get("type"));

    String mutableId = getMutableId(configSet);
    ManagedIndexSchema schema = schemaDesigner.loadLatestSchema(mutableId);

    // make it required
    Map<String, Object> updateField =
        Map.of("name", fieldName, "type", field.get("type"), "required", true);
    helper.updateField(configSet, updateField, schema);

    schema = schemaDesigner.loadLatestSchema(mutableId);
    SchemaField schemaField = schema.getField(fieldName);
    assertTrue(schemaField.isRequired());

    updateField =
        Map.of("name", fieldName, "type", field.get("type"), "required", false, "stored", false);
    helper.updateField(configSet, updateField, schema);
    schema = schemaDesigner.loadLatestSchema(mutableId);
    schemaField = schema.getField(fieldName);
    assertFalse(schemaField.isRequired());
    assertFalse(schemaField.stored());

    updateField =
        Map.of(
            "name",
            fieldName,
            "type",
            field.get("type"),
            "required",
            false,
            "stored",
            false,
            "multiValued",
            true);
    helper.updateField(configSet, updateField, schema);
    schema = schemaDesigner.loadLatestSchema(mutableId);
    schemaField = schema.getField(fieldName);
    assertFalse(schemaField.isRequired());
    assertFalse(schemaField.stored());
    assertTrue(schemaField.multiValued());

    updateField = Map.of("name", fieldName, "type", "strings", "copyDest", "_text_");
    helper.updateField(configSet, updateField, schema);
    schema = schemaDesigner.loadLatestSchema(mutableId);
    schemaField = schema.getField(fieldName);
    assertTrue(schemaField.multiValued());
    assertEquals("strings", schemaField.getType().getTypeName());
    assertFalse(schemaField.isRequired());
    assertTrue(schemaField.stored());
    List<String> srcFields = schema.getCopySources("_text_");
    assertEquals(List.of(fieldName), srcFields);

    // metadata equal to the field type's metadata is kept, not dropped as inherited
    Map<String, Object> meta = Map.of("dc:description", "keywords");
    Map<String, Object> typeArgs =
        new HashMap<>(schema.getFieldTypeByName("strings").getNamedPropertyValues(false));
    typeArgs.put(SchemaMetadata.META, meta);
    schema = schema.replaceFieldType("strings", (String) typeArgs.get("class"), typeArgs);
    schema.persistManagedSchema(false);
    schema = schemaDesigner.loadLatestSchema(mutableId);
    updateField =
        Map.of("name", fieldName, "type", "strings", "stored", false, SchemaMetadata.META, meta);
    helper.updateField(configSet, updateField, schema);
    schema = schemaDesigner.loadLatestSchema(mutableId);
    schemaField = schema.getField(fieldName);
    assertFalse(schemaField.stored());
    assertEquals("keywords", schemaField.getMetadata().get("dc:description"));
  }

  @SuppressWarnings({"unchecked"})
  public void testSchemaDiffEndpoint() throws Exception {
    String configSet = "testDiff";

    // Use the prep endpoint to prepare the new schema
    SchemaDesignerResponse response = schemaDesigner.prepNewSchema(configSet, null);
    assertNotNull(response.configSet);
    assertNotNull(response.schemaVersion);
    int schemaVersion = response.schemaVersion;

    // publish schema to a config set that can be used by real collections
    String collection = "diff456";
    schemaDesigner.publish(configSet, schemaVersion, collection, true, 1, 1, true, true, false);

    assertNotNull(cc.getZkController().zkStateReader.getCollection(collection));

    // Load the schema designer for the existing config set and make some changes to it
    ModifiableSolrParams reqParams = new ModifiableSolrParams();
    reqParams.set(CONFIG_SET_PARAM, configSet);
    when(mockReq.getParams()).thenReturn(reqParams);
    when(mockReq.getContentStreams()).thenReturn(null);
    response = schemaDesigner.analyze(configSet, null, null, null, null, true, false, null);

    // Update id field to not use docValues
    @SuppressWarnings("unchecked")
    List<SimpleOrderedMap<Object>> fields =
        (List<SimpleOrderedMap<Object>>) (List<?>) response.fields;
    SimpleOrderedMap<Object> idFieldMap =
        fields.stream().filter(field -> field.get("name").equals("id")).findFirst().get();
    idFieldMap.remove("copyDest"); // Don't include copyDest as it is not a property of SchemaField
    SimpleOrderedMap<Object> idFieldMapUpdated = idFieldMap.clone();
    idFieldMapUpdated.setVal(idFieldMapUpdated.indexOf("docValues", 0), Boolean.FALSE);
    idFieldMapUpdated.setVal(idFieldMapUpdated.indexOf("useDocValuesAsStored", 0), Boolean.FALSE);
    idFieldMapUpdated.setVal(idFieldMapUpdated.indexOf("uninvertible", 0), Boolean.TRUE);
    idFieldMapUpdated.setVal(
        idFieldMapUpdated.indexOf("omitTermFreqAndPositions", 0), Boolean.FALSE);

    idFieldMapUpdated.put("termVectors", Boolean.FALSE);
    schemaVersion = response.schemaVersion;

    SchemaDesignerUpdateRequestBody idFieldUpdate =
        SolrJacksonMapper.getObjectMapper()
            .convertValue(idFieldMapUpdated, SchemaDesignerUpdateRequestBody.class);
    response = schemaDesigner.updateSchemaObject(configSet, schemaVersion, idFieldUpdate);
    assertNull(response.updateError);

    // Add a new field
    schemaVersion = response.schemaVersion;
    // POST /schema-designer/{configSet}
    SchemaDesignerAddResponse addResponse =
        schemaDesigner.addSchemaObject(
            configSet, schemaVersion, loadAddBody("schema-designer/add-new-field.json"));
    assertNotNull(addResponse.field);

    // Add a new field type
    schemaVersion = addResponse.schemaVersion;
    // POST /schema-designer/{configSet}
    addResponse =
        schemaDesigner.addSchemaObject(
            configSet, schemaVersion, loadAddBody("schema-designer/add-new-type.json"));
    assertNotNull(addResponse.fieldType);

    // Let's do a diff now
    SchemaDesignerSchemaDiffResponse diffResp = schemaDesigner.getSchemaDiff(configSet);

    Map<String, Object> diff = diffResp.diff;

    // field asserts
    assertNotNull(diff.get("fields"));
    Map<String, Object> fieldsDiff = (Map<String, Object>) diff.get("fields");
    assertNotNull(fieldsDiff.get("updated"));
    Map<String, Object> mapDiff = (Map<String, Object>) fieldsDiff.get("updated");
    assertEquals(
        Arrays.asList(
            Map.of(
                "omitTermFreqAndPositions",
                true,
                "useDocValuesAsStored",
                true,
                "docValues",
                true,
                "uninvertible",
                false),
            Map.of(
                "omitTermFreqAndPositions",
                false,
                "useDocValuesAsStored",
                false,
                "docValues",
                false,
                "uninvertible",
                true)),
        mapDiff.get("id"));
    assertNotNull(fieldsDiff.get("added"));
    Map<String, Object> fieldsAdded = (Map<String, Object>) fieldsDiff.get("added");
    assertNotNull(fieldsAdded.get("keywords"));

    // field type asserts
    assertNotNull(diff.get("fieldTypes"));
    Map<String, Object> fieldTypesDiff = (Map<String, Object>) diff.get("fieldTypes");
    assertNotNull(fieldTypesDiff.get("added"));
    Map<String, Object> fieldTypesAdded = (Map<String, Object>) fieldTypesDiff.get("added");
    assertNotNull(fieldTypesAdded.get("test_txt"));
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testQueryReturnsErrorDetailsOnIndexingFailure() throws Exception {
    String configSet = "queryIndexErrTest";

    // Prep the schema and analyze sample docs so the temp collection and stored docs exist
    schemaDesigner.prepNewSchema(configSet, null);
    ContentStreamBase.StringStream stream =
        new ContentStreamBase.StringStream("[{\"id\":\"doc1\",\"title\":\"test doc\"}]", JSON_MIME);
    ModifiableSolrParams reqParams = new ModifiableSolrParams();
    reqParams.set(CONFIG_SET_PARAM, configSet);
    when(mockReq.getParams()).thenReturn(reqParams);
    when(mockReq.getContentStreams()).thenReturn(List.of(stream));
    schemaDesigner.analyze(configSet, null, null, null, null, null, null, null);

    // analyze() already populated the cache; invalidate it so query() below is forced to re-index.
    invalidateIndexedVersionCache(getMutableId(configSet));

    // Build an API instance that simulates indexing errors.
    Map<Object, Throwable> fakeErrors = new HashMap<>();
    fakeErrors.put("doc1", new RuntimeException("simulated indexing failure"));
    SchemaDesigner apiWithErrors =
        new SchemaDesigner(
            cc,
            SchemaDesigner.newSchemaSuggester(),
            SchemaDesigner.newSampleDocumentsLoader(),
            mockReq) {
          @Override
          protected Map<Object, Throwable> indexSampleDocsWithRebuildOnAnalysisError(
              ManagedIndexSchema schema,
              List<SolrInputDocument> docs,
              String collectionName,
              boolean asBatch,
              String[] analysisErrorHolder)
              throws IOException, SolrServerException {
            return fakeErrors;
          }
        };

    when(mockReq.getContentStreams()).thenReturn(null);
    FlexibleSolrJerseyResponse response = apiWithErrors.query(configSet);

    Map<String, Object> props = response.unknownProperties();
    assertNotNull("updateError must be present in error response", props.get(UPDATE_ERROR));
    assertEquals(400, props.get("updateErrorCode"));
    Map<Object, Throwable> details = (Map<Object, Throwable>) props.get(ERROR_DETAILS);
    assertNotNull("errorDetails must be present in error response", details);
    assertTrue("errorDetails must contain the failing doc id", details.containsKey("doc1"));
  }

  @Test
  public void testAnalyzeIgnoresClientCopyFromWhenConfigSetAlreadyExists() throws Exception {
    String configSet = "copyFromExistingTest";

    ModifiableSolrParams reqParams = new ModifiableSolrParams();
    reqParams.set(CONFIG_SET_PARAM, configSet);
    when(mockReq.getParams()).thenReturn(reqParams);
    ContentStreamBase.StringStream stream =
        new ContentStreamBase.StringStream("[{\"id\":\"doc1\",\"title\":\"test doc\"}]", JSON_MIME);
    when(mockReq.getContentStreams()).thenReturn(List.of(stream));

    // configSet doesn't exist yet, so copyFrom falls back to _default; then publish it so
    // configExists(configSet) becomes true (disableDesigner=false so it can be reopened below).
    SchemaDesignerResponse response =
        schemaDesigner.analyze(configSet, null, null, null, List.of("en"), null, null, null);
    when(mockReq.getContentStreams()).thenReturn(null);
    schemaDesigner.publish(
        configSet, response.schemaVersion, null, false, 1, 1, false, true, false);

    // Reopen with a language change (forces syncLanguageSpecificObjectsAndFiles) and a bogus
    // copyFrom; copyFrom must be ignored since configSet already exists.
    SchemaDesignerResponse reopened =
        schemaDesigner.analyze(
            configSet, null, "does-not-exist-config", null, List.of("en", "fr"), null, null, null);
    assertNotNull(reopened.configSet);
  }

  @Test
  public void testIndexedVersionCachePersistsAcrossSchemaDesignerInstances() throws Exception {
    String configSet = "indexedVersionCacheTest";

    schemaDesigner.prepNewSchema(configSet, null);
    ModifiableSolrParams reqParams = new ModifiableSolrParams();
    reqParams.set(CONFIG_SET_PARAM, configSet);
    when(mockReq.getParams()).thenReturn(reqParams);
    when(mockReq.getContentStreams())
        .thenReturn(
            List.of(
                new ContentStreamBase.StringStream(
                    "[{\"id\":\"doc1\",\"title\":\"test doc\"}]", JSON_MIME)));
    schemaDesigner.analyze(configSet, null, null, null, null, null, null, null);
    when(mockReq.getContentStreams()).thenReturn(null);

    // analyze() already indexes the sample docs itself (for field-guessing) and marks the cache
    // up-to-date via buildSchemaDesignerResponse, so invalidate it here to simulate "the schema
    // changed since the last index" and force the next query() to need a genuine rebuild.
    String mutableId = getMutableId(configSet);
    invalidateIndexedVersionCache(mutableId);

    // SchemaDesigner is instantiated fresh per JAX-RS request in production (see the @Inject
    // constructor), so simulate two separate requests querying the same configSet, each with its
    // own new instance, and count how many times the sample-doc rebuild actually runs.
    AtomicInteger rebuildCount = new AtomicInteger();
    for (int i = 0; i < 2; i++) {
      SchemaDesigner perRequestInstance =
          new SchemaDesigner(
              cc,
              SchemaDesigner.newSchemaSuggester(),
              SchemaDesigner.newSampleDocumentsLoader(),
              mockReq) {
            @Override
            protected Map<Object, Throwable> indexSampleDocsWithRebuildOnAnalysisError(
                ManagedIndexSchema schema,
                List<SolrInputDocument> docs,
                String collectionName,
                boolean asBatch,
                String[] analysisErrorHolder)
                throws IOException, SolrServerException {
              rebuildCount.incrementAndGet();
              return super.indexSampleDocsWithRebuildOnAnalysisError(
                  schema, docs, collectionName, asBatch, analysisErrorHolder);
            }
          };
      perRequestInstance.query(configSet);
    }

    // Only the first (post-invalidation) query should need to rebuild; the second, from a fresh
    // instance, should hit the shared cache.
    assertEquals(
        "a fresh SchemaDesigner instance querying an unchanged schema should hit the shared "
            + "indexedVersion cache and skip re-indexing, not rebuild again",
        1,
        rebuildCount.get());
  }

  @Test
  public void testDeleteSchemaObjects() throws Exception {
    String configSet = "deleteSchemaObjects";
    int schemaVersion = schemaDesigner.prepNewSchema(configSet, null).schemaVersion;

    schemaVersion =
        schemaDesigner.addSchemaObject(
                configSet, schemaVersion, loadAddBody("schema-designer/add-new-field.json"))
            .schemaVersion;
    SchemaDesignerAddRequestBody addCopyField = new SchemaDesignerAddRequestBody();
    addCopyField.addCopyField = Map.of("source", "keywords", "dest", "_text_");
    schemaVersion =
        schemaDesigner.addSchemaObject(configSet, schemaVersion, addCopyField).schemaVersion;
    String mutableId = getMutableId(configSet);
    assertEquals(
        1, schemaDesigner.loadLatestSchema(mutableId).getCopyFieldsList("keywords").size());

    // deleting a field also deletes the copy fields from it
    SchemaDesignerResponse response =
        schemaDesigner.deleteField(configSet, "keywords", schemaVersion);
    assertNull(response.updateError);
    assertFalse(names(response.fields).contains("keywords"));
    ManagedIndexSchema schema = schemaDesigner.loadLatestSchema(mutableId);
    assertFalse(schema.hasExplicitField("keywords"));
    assertTrue(schema.getCopySources("_text_").isEmpty());
    schemaVersion = response.schemaVersion;

    response = schemaDesigner.deleteDynamicField(configSet, "*_s", schemaVersion);
    assertFalse(names(response.dynamicFields).contains("*_s"));
    schemaVersion = response.schemaVersion;

    schemaVersion =
        schemaDesigner.addSchemaObject(
                configSet, schemaVersion, loadAddBody("schema-designer/add-new-type.json"))
            .schemaVersion;
    response = schemaDesigner.deleteFieldType(configSet, "test_txt", schemaVersion);
    assertFalse(names(response.fieldTypes).contains("test_txt"));
    final int finalVersion = response.schemaVersion;

    // the Schema API refuses to delete a field type that fields still use
    expectThrows(
        SolrException.class,
        () -> schemaDesigner.deleteFieldType(configSet, "string", finalVersion));
    for (String field : List.of("id", "_version_", "_root_", "_nest_path_")) {
      SolrException exc =
          expectThrows(
              SolrException.class,
              () -> schemaDesigner.deleteField(configSet, field, finalVersion));
      assertEquals(field, SolrException.ErrorCode.BAD_REQUEST.code, exc.code());
    }
    assertTrue(schemaDesigner.loadLatestSchema(mutableId).hasExplicitField("id"));

    SolrException missing =
        expectThrows(
            SolrException.class,
            () -> schemaDesigner.deleteDynamicField(configSet, "*_nope", finalVersion));
    assertEquals(SolrException.ErrorCode.NOT_FOUND.code, missing.code());
  }

  @Test
  public void testDeleteFieldReindexesSampleDocs() throws Exception {
    String configSet = "deleteFieldReindex";
    String json =
        """
        [{"id":"1","title":"first","genre_s":"drama"},
         {"id":"2","title":"second","genre_s":"comedy"}]
        """;
    when(mockReq.getContentStreams())
        .thenReturn(List.of(new ContentStreamBase.StringStream(json, JSON_MIME)));
    SchemaDesignerResponse response =
        schemaDesigner.analyze(configSet, null, null, null, null, true, true, false);
    assertTrue(names(response.fields).contains("title"));
    assertEquals(Integer.valueOf(2), response.numDocs);

    // field guessing adds a field back if the sample docs still have it
    response = schemaDesigner.deleteField(configSet, "title", response.schemaVersion);
    assertNull(response.updateError);
    assertTrue(names(response.fields).contains("title"));
  }

  @Test
  public void testParseProcessorsFollowSampleValues() throws Exception {
    String techproducts = "parseProcessorsTechproducts";
    cluster.uploadConfigSet(ExternalPaths.TECHPRODUCTS_CONFIGSET, techproducts);
    String configSet = "parseProcessors";
    // techproducts has no parse processors, so these only index if the designer adds them
    String json =
        """
        [{"id":"1","released":"2004-02-20","views":"1,234","price":"2,345.5"},
         {"id":"2","released":"2005-03-21","views":"2,000","price":"10.25"}]
        """;
    when(mockReq.getContentStreams())
        .thenReturn(List.of(new ContentStreamBase.StringStream(json, JSON_MIME)));
    SchemaDesignerResponse response =
        schemaDesigner.analyze(configSet, null, techproducts, null, null, true, true, false);
    assertNull(response.updateError);
    assertEquals(2L, countSampleDocs(configSet));

    String date = SchemaDesignerUpdateProcessors.Parser.DATE.processorName;
    String integer = SchemaDesignerUpdateProcessors.Parser.INT.processorName;
    String fl = SchemaDesignerUpdateProcessors.Parser.FLOAT.processorName;
    assertEquals(Set.of(date, integer, fl), installedProcessors(configSet));
    for (String paramSet : SchemaDesignerUpdateProcessors.UPDATE_PARAM_SETS) {
      assertEquals(date + "," + integer + "," + fl, processorParam(configSet, paramSet));
    }

    // the diff shows the config changes, and the files are listed but read-only
    SchemaDesignerSchemaDiffResponse diff = schemaDesigner.getSchemaDiff(configSet);
    Map<?, ?> overlayAdded =
        configChanges(diff, ConfigOverlay.RESOURCE_NAME, ManagedSchemaDiff.ADDED_KEY_STRING);
    assertTrue(overlayAdded.containsKey("updateProcessor/" + date));
    assertTrue(overlayAdded.containsKey("userProps/update.autoCreateFields"));
    Map<?, ?> paramsAdded =
        configChanges(diff, RequestParams.RESOURCE, ManagedSchemaDiff.ADDED_KEY_STRING);
    assertTrue(paramsAdded.containsKey("params/_UPDATE/processor"));
    assertTrue(response.files.containsAll(ConfigFilesDiff.FILES));
    assertEquals(ConfigFilesDiff.FILES, response.readOnlyFiles);
    SolrException readOnly =
        expectThrows(
            SolrException.class,
            () ->
                schemaDesigner.updateFileContents(
                    configSet,
                    ConfigOverlay.RESOURCE_NAME,
                    new ByteArrayInputStream("{}".getBytes(StandardCharsets.UTF_8))));
    assertEquals(SolrException.ErrorCode.BAD_REQUEST.code, readOnly.code());

    // once no field needs a parser, the designer removes it
    SchemaDesignerUpdateRequestBody toString = new SchemaDesignerUpdateRequestBody();
    response.fields.stream()
        .filter(f -> "released".equals(f.get("name")))
        .findFirst()
        .orElseThrow()
        .forEach(toString::setAdditionalProperty);
    toString.name = "released";
    toString.setAdditionalProperty("type", "string");
    response = schemaDesigner.updateSchemaObject(configSet, response.schemaVersion, toString);
    assertNull(response.updateError);
    assertEquals(Set.of(integer, fl), installedProcessors(configSet));
    assertEquals(integer + "," + fl, processorParam(configSet, "_UPDATE"));
  }

  @Test
  public void testNoParseProcessorsForValuesFieldTypesRead() throws Exception {
    String configSet = "noParseProcessors";
    String json =
        """
        [{"id":"1","released":"2004-02-20T00:00:00Z","views":1234}]
        """;
    when(mockReq.getContentStreams())
        .thenReturn(List.of(new ContentStreamBase.StringStream(json, JSON_MIME)));
    SchemaDesignerResponse response =
        schemaDesigner.analyze(configSet, null, null, null, null, true, true, false);
    assertNull(response.updateError);
    assertEquals(Set.of(), installedProcessors(configSet));
    assertNull(processorParam(configSet, "_UPDATE"));
    assertNull(schemaDesigner.getSchemaDiff(configSet).configDiff.get(RequestParams.RESOURCE));
  }

  private static Map<?, ?> configChanges(
      SchemaDesignerSchemaDiffResponse diff, String file, String change) {
    Map<?, ?> fileDiff = (Map<?, ?>) diff.configDiff.get(file);
    Object changes = fileDiff == null ? null : fileDiff.get(change);
    return changes == null ? Map.of() : (Map<?, ?>) changes;
  }

  private long countSampleDocs(String configSet) throws Exception {
    return cluster
        .getSolrClient()
        .query(getMutableId(configSet), new SolrQuery("*:*"))
        .getResults()
        .getNumFound();
  }

  @SuppressWarnings("unchecked")
  private Map<String, Object> readConfigJson(String configSet, String file) throws Exception {
    byte[] data =
        cluster
            .getJettySolrRunner(0)
            .getCoreContainer()
            .getConfigSetService()
            .downloadFileFromConfig(getMutableId(configSet), file);
    return (Map<String, Object>) Utils.fromJSON(data);
  }

  private Set<String> installedProcessors(String configSet) throws Exception {
    Map<?, ?> processors =
        (Map<?, ?>) readConfigJson(configSet, ConfigOverlay.RESOURCE_NAME).get("updateProcessor");
    if (processors == null) {
      return Set.of();
    }
    return processors.keySet().stream()
        .map(String::valueOf)
        .filter(name -> name.startsWith(SchemaDesignerUpdateProcessors.NAME_PREFIX))
        .collect(Collectors.toSet());
  }

  private String processorParam(String configSet, String paramSet) throws Exception {
    Map<?, ?> paramSets =
        (Map<?, ?>) readConfigJson(configSet, RequestParams.RESOURCE).get("params");
    Map<?, ?> params = paramSets == null ? null : (Map<?, ?>) paramSets.get(paramSet);
    return params == null ? null : (String) params.get("processor");
  }

  @Test
  public void testSampleFieldsMatchingDynamicFieldsAreNotAdded() throws Exception {
    String configSet = "dynamicFieldMatches";
    String json =
        """
        [{"id":"1","title":"first","genre_s":"drama","pages_i":100},
         {"id":"2","title":"second","genre_s":"comedy","pages_i":200}]
        """;
    SchemaDesignerResponse response = analyzeSample(configSet, null, json);
    assertTrue(names(response.fields).contains("title"));
    assertFalse(names(response.fields).contains("genre_s"));
    assertFalse(names(response.fields).contains("pages_i"));
    assertEquals(List.of("genre_s", "pages_i"), names(response.dynamicFieldMatches));
    Map<String, Object> genre = response.dynamicFieldMatches.getFirst();
    assertEquals("*_s", genre.get("dynamicBase"));
    assertEquals("string", genre.get("type"));
    assertEquals("*_i", response.dynamicFieldMatches.get(1).get("dynamicBase"));

    // editing a dynamic field match adds it as an explicit field
    SchemaDesignerUpdateRequestBody update = updateBodyFrom(genre);
    update.setAdditionalProperty("stored", false);
    SchemaDesignerUpdateResponse updateResponse =
        schemaDesigner.updateSchemaObject(configSet, response.schemaVersion, update);
    assertNull(updateResponse.updateError);
    assertEquals("field", updateResponse.updateType);
    assertEquals(Boolean.FALSE, updateResponse.field.get("stored"));
    assertTrue(names(updateResponse.fields).contains("genre_s"));
    assertEquals(List.of("pages_i"), names(updateResponse.dynamicFieldMatches));

    // deleting the explicit field hands genre_s back to the *_s dynamic field
    response = schemaDesigner.deleteField(configSet, "genre_s", updateResponse.schemaVersion);
    assertNull(response.updateError);
    assertFalse(names(response.fields).contains("genre_s"));
    assertEquals(List.of("genre_s", "pages_i"), names(response.dynamicFieldMatches));

    // without dynamic fields, re-analyzing guesses explicit fields for them
    response =
        schemaDesigner.analyze(
            configSet, response.schemaVersion, null, null, null, false, true, false);
    assertTrue(names(response.fields).containsAll(List.of("genre_s", "pages_i")));
    assertTrue(response.dynamicFieldMatches.isEmpty());
  }

  @Test
  public void testMultiValuedSampleFieldOnSingleValuedDynamicFieldIsAdded() throws Exception {
    String configSet = "dynamicFieldMultiValued";
    String json =
        """
        [{"id":"1","genre_s":["drama","comedy"],"color_s":"red"}]
        """;
    SchemaDesignerResponse response = analyzeSample(configSet, null, json);
    assertNull(response.updateError);
    Map<String, Object> genre =
        response.fields.stream()
            .filter(f -> "genre_s".equals(f.get("name")))
            .findFirst()
            .orElseThrow();
    assertEquals("string", genre.get("type"));
    assertEquals(Boolean.TRUE, genre.get("multiValued"));
    assertEquals(List.of("color_s"), names(response.dynamicFieldMatches));
  }

  @Test
  public void testFailedUpdateOfDynamicFieldMatchKeepsDynamicBase() throws Exception {
    String configSet = "dynamicFieldFailedUpdate";
    String json =
        """
        [{"id":"1","genre_s":"drama"}]
        """;
    SchemaDesignerResponse response = analyzeSample(configSet, null, json);

    SchemaDesignerUpdateRequestBody update =
        updateBodyFrom(response.dynamicFieldMatches.getFirst());
    update.setAdditionalProperty("type", "pint");
    SchemaDesignerUpdateResponse updateResponse =
        schemaDesigner.updateSchemaObject(configSet, response.schemaVersion, update);
    assertNotNull(updateResponse.updateError);
    assertEquals("*_s", updateResponse.field.get("dynamicBase"));
    assertEquals(List.of("genre_s"), names(updateResponse.dynamicFieldMatches));
  }

  @Test
  public void testAddCopyFieldKeepsMaxCharsAndRejectsUnknownProperties() throws Exception {
    String configSet = "addCopyFieldProps";
    int schemaVersion = schemaDesigner.prepNewSchema(configSet, null).schemaVersion;
    schemaVersion =
        schemaDesigner.addSchemaObject(
                configSet, schemaVersion, loadAddBody("schema-designer/add-new-field.json"))
            .schemaVersion;

    SchemaDesignerAddRequestBody addCopy = new SchemaDesignerAddRequestBody();
    addCopy.addCopyField = Map.of("source", "keywords", "dest", "_text_", "maxChars", 20);
    schemaVersion = schemaDesigner.addSchemaObject(configSet, schemaVersion, addCopy).schemaVersion;
    assertEquals(Map.of("_text_", 20), copyFieldLimits(configSet, "keywords"));

    addCopy.addCopyField = Map.of("source", "id", "dest", List.of("_text_", "keywords"));
    schemaVersion = schemaDesigner.addSchemaObject(configSet, schemaVersion, addCopy).schemaVersion;
    assertEquals(Set.of("_text_", "keywords"), copyFieldLimits(configSet, "id").keySet());

    addCopy.addCopyField = Map.of("source", "keywords", "dest", "id", "maxchars", 20);
    final int finalVersion = schemaVersion;
    SolrException exc =
        expectThrows(
            SolrException.class,
            () -> schemaDesigner.addSchemaObject(configSet, finalVersion, addCopy));
    assertEquals(SolrException.ErrorCode.BAD_REQUEST.code, exc.code());
    assertTrue(
        exc.getMessage(),
        exc.getMessage().contains("Unknown property 'maxchars' in 'add-copy-field'"));
    assertEquals(Set.of("_text_"), copyFieldLimits(configSet, "keywords").keySet());
  }

  private Map<String, Integer> copyFieldLimits(String configSet, String source) {
    return schemaDesigner
        .loadLatestSchema(getMutableId(configSet))
        .getCopyFieldsList(source)
        .stream()
        .collect(Collectors.toMap(cf -> cf.getDestination().getName(), cf -> cf.getMaxChars()));
  }

  @Test
  public void testUpdateDynamicFieldMatchKeepsPatternCopyFields() throws Exception {
    String configSet = "dynamicFieldCopyFields";
    String json =
        """
        [{"id":"1","genre_s":"drama"}]
        """;
    SchemaDesignerResponse response = analyzeSample(configSet, null, json);

    SchemaDesignerAddRequestBody addCopy = new SchemaDesignerAddRequestBody();
    addCopy.addCopyField = Map.of("source", "*_s", "dest", "_text_");
    SchemaDesignerAddResponse addResponse =
        schemaDesigner.addSchemaObject(configSet, response.schemaVersion, addCopy);
    Map<String, Object> genre = addResponse.dynamicFieldMatches.getFirst();
    assertEquals("_text_", genre.get("copyDest"));

    // keeping the pattern's copy field doesn't add an explicit one
    SchemaDesignerUpdateRequestBody update = updateBodyFrom(genre);
    update.setAdditionalProperty("stored", false);
    SchemaDesignerUpdateResponse updateResponse =
        schemaDesigner.updateSchemaObject(configSet, addResponse.schemaVersion, update);
    assertNull(updateResponse.updateError);
    ManagedIndexSchema schema = schemaDesigner.loadLatestSchema(getMutableId(configSet));
    assertFalse(schema.getCopyFieldsMap().containsKey("genre_s"));

    // clearing copyDest leaves the pattern's copy field alone
    update.setAdditionalProperty("copyDest", "");
    update.setAdditionalProperty("stored", true);
    updateResponse =
        schemaDesigner.updateSchemaObject(configSet, updateResponse.schemaVersion, update);
    assertNull(updateResponse.updateError);
    schema = schemaDesigner.loadLatestSchema(getMutableId(configSet));
    assertEquals(
        List.of("_text_"),
        schema.getCopyFieldsList("genre_s").stream()
            .map(cf -> cf.getDestination().getName())
            .toList());
  }

  @Test
  public void testCatchAllDynamicFieldDoesNotPreventFieldGuessing() throws Exception {
    String configSet = "dynamicFieldCatchAll";
    SchemaDesignerResponse response = schemaDesigner.prepNewSchema(configSet, null);
    SchemaDesignerAddRequestBody addCatchAll = new SchemaDesignerAddRequestBody();
    addCatchAll.addDynamicField = Map.of("name", "*", "type", "string");
    SchemaDesignerAddResponse addResponse =
        schemaDesigner.addSchemaObject(configSet, response.schemaVersion, addCatchAll);

    String json =
        """
        [{"id":"1","color":"red","genre_s":"drama"}]
        """;
    response = analyzeSample(configSet, addResponse.schemaVersion, json);
    assertTrue(names(response.fields).contains("color"));
    assertEquals(List.of("genre_s"), names(response.dynamicFieldMatches));
  }

  private SchemaDesignerResponse analyzeSample(String configSet, Integer schemaVersion, String json)
      throws Exception {
    when(mockReq.getContentStreams())
        .thenReturn(List.of(new ContentStreamBase.StringStream(json, JSON_MIME)));
    return schemaDesigner.analyze(configSet, schemaVersion, null, null, null, true, true, false);
  }

  private static SchemaDesignerUpdateRequestBody updateBodyFrom(Map<String, Object> field) {
    SchemaDesignerUpdateRequestBody update = new SchemaDesignerUpdateRequestBody();
    field.forEach(update::setAdditionalProperty);
    update.name = (String) field.get("name");
    return update;
  }

  private static List<Object> names(List<Map<String, Object>> objects) {
    return objects.stream().map(m -> m.get("name")).toList();
  }

  @Test
  public void testRequireSchemaVersionRejectsNegativeValues() throws Exception {
    String configSet = "schemaVersionValidation";
    schemaDesigner.prepNewSchema(configSet, null);

    // null schemaVersion must be rejected
    SolrException nullEx =
        expectThrows(
            SolrException.class, () -> schemaDesigner.addSchemaObject(configSet, null, null));
    assertEquals(SolrException.ErrorCode.BAD_REQUEST.code, nullEx.code());

    // negative schemaVersion must be rejected (was previously bypassing validation)
    SolrException negEx =
        expectThrows(
            SolrException.class, () -> schemaDesigner.addSchemaObject(configSet, -1, null));
    assertEquals(SolrException.ErrorCode.BAD_REQUEST.code, negEx.code());

    // same contract must hold for updateSchemaObject
    SolrException updateNegEx =
        expectThrows(
            SolrException.class, () -> schemaDesigner.updateSchemaObject(configSet, -1, null));
    assertEquals(SolrException.ErrorCode.BAD_REQUEST.code, updateNegEx.code());
  }

  protected void assertDesignerSettings(Map<String, Object> expected, Map<String, Object> actual) {
    for (String expKey : expected.keySet()) {
      Object expValue = expected.get(expKey);
      assertEquals(
          "Value for designer setting '" + expKey + "' not match expected!",
          expValue,
          actual.get(expKey));
    }
  }

  protected void assertDesignerSettings(
      Map<String, Object> expected, SchemaDesignerResponse response) {
    Map<String, Object> actual = new HashMap<>();
    actual.put(LANGUAGES_PARAM, response.languages);
    actual.put(ENABLE_FIELD_GUESSING_PARAM, response.enableFieldGuessing);
    actual.put(ENABLE_DYNAMIC_FIELDS_PARAM, response.enableDynamicFields);
    actual.put(ENABLE_NESTED_DOCS_PARAM, response.enableNestedDocs);
    actual.put(COPY_FROM_PARAM, response.copyFrom);
    assertDesignerSettings(expected, actual);
  }

  protected void assertDesignerSettings(
      Map<String, Object> expected, SchemaDesignerInfoResponse response) {
    Map<String, Object> actual = new HashMap<>();
    actual.put(LANGUAGES_PARAM, response.languages);
    actual.put(ENABLE_FIELD_GUESSING_PARAM, response.enableFieldGuessing);
    actual.put(ENABLE_DYNAMIC_FIELDS_PARAM, response.enableDynamicFields);
    actual.put(ENABLE_NESTED_DOCS_PARAM, response.enableNestedDocs);
    actual.put(COPY_FROM_PARAM, response.copyFrom);
    assertDesignerSettings(expected, actual);
  }

  private SchemaDesignerAddRequestBody loadAddBody(String fixturePath) throws IOException {
    return SolrJacksonMapper.getObjectMapper()
        .readValue(getFile(fixturePath).toFile(), SchemaDesignerAddRequestBody.class);
  }

  private SchemaDesignerUpdateRequestBody loadUpdateBody(String fixturePath) throws IOException {
    return SolrJacksonMapper.getObjectMapper()
        .readValue(getFile(fixturePath).toFile(), SchemaDesignerUpdateRequestBody.class);
  }
}
