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

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.solr.cloud.ZkController;
import org.apache.solr.cloud.ZkSolrResourceLoader;
import org.apache.solr.common.util.StrUtils;
import org.apache.solr.common.util.Utils;
import org.apache.solr.core.ConfigOverlay;
import org.apache.solr.core.RequestParams;
import org.apache.solr.schema.DateValueFieldType;
import org.apache.solr.schema.DoubleValueFieldType;
import org.apache.solr.schema.FloatValueFieldType;
import org.apache.solr.schema.IndexSchema;
import org.apache.solr.schema.IntValueFieldType;
import org.apache.solr.schema.LongValueFieldType;
import org.apache.solr.schema.SchemaField;
import org.apache.solr.update.processor.ParseDateFieldUpdateProcessorFactory;
import org.apache.solr.update.processor.ParseDoubleFieldUpdateProcessorFactory;
import org.apache.solr.update.processor.ParseFloatFieldUpdateProcessorFactory;
import org.apache.solr.update.processor.ParseIntFieldUpdateProcessorFactory;
import org.apache.solr.update.processor.ParseLongFieldUpdateProcessorFactory;
import org.apache.solr.update.processor.UpdateRequestProcessorFactory;

/**
 * Installs the parse update processors that a designed schema needs to index its sample documents,
 * such as one that parses date-only values like {@code 2004-02-20} for a date field. They're
 * defined in {@code configoverlay.json} and run for every update request through the {@code
 * processor} parameter of the {@code _UPDATE*} param sets in {@code params.json}, so they work
 * whatever update chain the configSet uses, including after field guessing is turned off.
 */
class SchemaDesignerUpdateProcessors {

  /** Names of the processors the designer manages start with this. */
  static final String NAME_PREFIX = "schema-designer-";

  /** The param sets of the implicit update handlers, see {@code ImplicitPlugins.json}. */
  static final List<String> UPDATE_PARAM_SETS =
      List.of(
          "_UPDATE",
          "_UPDATE_JSON",
          "_UPDATE_JSON_DOCS",
          "_UPDATE_CSV",
          "_UPDATE_NDJSON",
          "_UPDATE_CBOR");

  private static final String UPDATE_PROCESSOR = "updateProcessor";
  private static final String PROCESSOR_PARAM = "processor";

  /** A parse processor and the field types whose string values it converts. */
  enum Parser {
    DATE(
        "parse-date",
        ParseDateFieldUpdateProcessorFactory.class,
        DateValueFieldType.class,
        Map.of("format", DefaultSchemaSuggester.DEFAULT_DATE_TIME_PATTERNS)),
    INT("parse-int", ParseIntFieldUpdateProcessorFactory.class, IntValueFieldType.class, Map.of()),
    LONG(
        "parse-long",
        ParseLongFieldUpdateProcessorFactory.class,
        LongValueFieldType.class,
        Map.of()),
    FLOAT(
        "parse-float",
        ParseFloatFieldUpdateProcessorFactory.class,
        FloatValueFieldType.class,
        Map.of()),
    DOUBLE(
        "parse-double",
        ParseDoubleFieldUpdateProcessorFactory.class,
        DoubleValueFieldType.class,
        Map.of());

    final String processorName;
    private final Class<? extends UpdateRequestProcessorFactory> factory;
    private final Class<?> fieldType;
    private final Map<String, Object> args;

    Parser(
        String name,
        Class<? extends UpdateRequestProcessorFactory> factory,
        Class<?> fieldType,
        Map<String, Object> args) {
      this.processorName = NAME_PREFIX + name;
      this.factory = factory;
      this.fieldType = fieldType;
      this.args = args;
    }

    /** The processor's definition, as the Config API's {@code add-updateprocessor} takes it. */
    Map<String, Object> definition() {
      Map<String, Object> definition = new LinkedHashMap<>();
      definition.put("name", processorName);
      definition.put("class", "solr." + factory.getSimpleName());
      definition.putAll(args);
      return definition;
    }

    boolean converts(SchemaField field) {
      return fieldType.isInstance(field.getType());
    }
  }

  private final SchemaDesignerConfigSetHelper configSetHelper;
  private final SchemaDesignerSettingsDAO settingsDAO;

  SchemaDesignerUpdateProcessors(
      SchemaDesignerConfigSetHelper configSetHelper, SchemaDesignerSettingsDAO settingsDAO) {
    this.configSetHelper = configSetHelper;
    this.settingsDAO = settingsDAO;
  }

  /**
   * The parsers needed to index the sample values: one for each field type that has string values
   * the field type can't read as they are.
   *
   * @param sampleValues the sample values of each field, as {@link
   *     SchemaSuggester#transposeDocs(List)} returns them
   */
  static Set<Parser> needed(Map<String, List<Object>> sampleValues, IndexSchema schema) {
    Set<Parser> needed = EnumSet.noneOf(Parser.class);
    for (Map.Entry<String, List<Object>> entry : sampleValues.entrySet()) {
      SchemaField field = schema.getFieldOrNull(entry.getKey());
      if (field == null) {
        continue;
      }
      for (Parser parser : Parser.values()) {
        if (!needed.contains(parser)
            && parser.converts(field)
            && entry.getValue().stream().anyMatch(value -> needsParsing(field, value))) {
          needed.add(parser);
        }
      }
    }
    return needed;
  }

  private static boolean needsParsing(SchemaField field, Object value) {
    if (value instanceof Collection<?> values) {
      return values.stream().anyMatch(v -> needsParsing(field, v));
    }
    if (!(value instanceof CharSequence)) {
      return false;
    }
    try {
      field.getType().toNativeType(value);
      return false;
    } catch (RuntimeException e) {
      return true;
    }
  }

  /**
   * Installs the {@code needed} parsers in the configSet and removes the other parsers the designer
   * installed earlier.
   *
   * @return whether the configSet changed, so the collection using it needs a reload
   */
  boolean sync(String configSet, Set<Parser> needed) throws IOException {
    boolean overlayChanged = syncOverlay(configSet, needed);
    boolean paramsChanged = syncParams(configSet, needed);
    return overlayChanged || paramsChanged;
  }

  private boolean syncOverlay(String configSet, Set<Parser> needed) throws IOException {
    ConfigOverlay overlay = settingsDAO.getConfigOverlay(configSet);
    if (overlay == null) {
      overlay = new ConfigOverlay(null, -1);
    }
    Map<String, Map<String, Object>> installed = overlay.getNamedPlugins(UPDATE_PROCESSOR);
    ConfigOverlay updated = overlay;
    for (Parser parser : Parser.values()) {
      Map<String, Object> current = installed.get(parser.processorName);
      if (needed.contains(parser)) {
        Map<String, Object> definition = parser.definition();
        if (!definition.equals(current)) {
          updated = updated.addNamedPlugin(definition, UPDATE_PROCESSOR);
        }
      } else if (current != null) {
        updated = updated.deleteNamedPlugin(parser.processorName, UPDATE_PROCESSOR);
      }
    }
    if (updated == overlay) {
      return false;
    }
    settingsDAO.persistConfigOverlay(configSet, updated);
    return true;
  }

  private boolean syncParams(String configSet, Set<Parser> needed) throws IOException {
    try (ZkSolrResourceLoader loader = configSetHelper.zkLoaderForConfigSet(configSet)) {
      RequestParams params = RequestParams.getFreshRequestParams(loader, null);
      RequestParams updated = params;
      for (String paramSetName : UPDATE_PARAM_SETS) {
        RequestParams.ParamSet paramSet = updated.getParams(paramSetName);
        Map<String, Object> values =
            paramSet == null
                ? new LinkedHashMap<>()
                : Utils.convertToMap(paramSet, new LinkedHashMap<>());
        List<String> processors = new ArrayList<>();
        needed.forEach(parser -> processors.add(parser.processorName));
        Object current = values.get(PROCESSOR_PARAM);
        if (current != null) {
          StrUtils.splitSmart(current.toString(), ',').stream()
              .map(String::trim)
              .filter(name -> !name.isEmpty() && !name.startsWith(NAME_PREFIX))
              .forEach(processors::add);
        }
        String processorParam = processors.isEmpty() ? null : String.join(",", processors);
        if (processorParam == null ? current == null : processorParam.equals(current)) {
          continue;
        }
        if (processorParam == null) {
          values.remove(PROCESSOR_PARAM);
        } else {
          values.put(PROCESSOR_PARAM, processorParam);
        }
        boolean onlyMetadata = values.keySet().stream().allMatch(String::isEmpty);
        updated =
            updated.setParams(
                paramSetName, onlyMetadata ? null : RequestParams.createParamSet(values, null));
      }
      if (updated == params) {
        return false;
      }
      ZkController.persistConfigResourceToZooKeeper(
          loader, params.getZnodeVersion(), RequestParams.RESOURCE, updated.toByteArray(), true);
      return true;
    }
  }
}
