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
import java.util.Arrays;
import java.util.Collection;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import org.apache.solr.cloud.ZkController;
import org.apache.solr.cloud.ZkSolrResourceLoader;
import org.apache.solr.common.util.StrUtils;
import org.apache.solr.common.util.Utils;
import org.apache.solr.core.ConfigOverlay;
import org.apache.solr.core.RequestParams;
import org.apache.solr.core.SolrConfig;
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
    DATE(ParseDateFieldUpdateProcessorFactory.class, DateValueFieldType.class),
    INT(ParseIntFieldUpdateProcessorFactory.class, IntValueFieldType.class),
    LONG(ParseLongFieldUpdateProcessorFactory.class, LongValueFieldType.class),
    FLOAT(ParseFloatFieldUpdateProcessorFactory.class, FloatValueFieldType.class),
    DOUBLE(ParseDoubleFieldUpdateProcessorFactory.class, DoubleValueFieldType.class);

    final String processorName = NAME_PREFIX + "parse-" + name().toLowerCase(Locale.ROOT);
    private final Class<? extends UpdateRequestProcessorFactory> factory;
    private final Class<?> fieldType;

    Parser(Class<? extends UpdateRequestProcessorFactory> factory, Class<?> fieldType) {
      this.factory = factory;
      this.fieldType = fieldType;
    }

    /** The processor's definition, as the Config API's {@code add-updateprocessor} takes it. */
    Map<String, Object> definition() {
      Map<String, Object> definition = new LinkedHashMap<>();
      definition.put("name", processorName);
      definition.put("class", "solr." + factory.getSimpleName());
      if (this == DATE) {
        // parse what the suggester guesses as dates
        definition.put("format", DefaultSchemaSuggester.DEFAULT_DATE_TIME_PATTERNS);
      }
      return definition;
    }
  }

  private final SchemaDesignerConfigSetHelper configSetHelper;

  SchemaDesignerUpdateProcessors(SchemaDesignerConfigSetHelper configSetHelper) {
    this.configSetHelper = configSetHelper;
  }

  /**
   * The parsers needed to index the sample values: one for each field type that has string values
   * the field type can't read as they are.
   */
  private static Set<Parser> needed(Map<String, List<Object>> sampleValues, IndexSchema schema) {
    Set<Parser> needed = EnumSet.noneOf(Parser.class);
    sampleValues.forEach(
        (name, values) -> {
          SchemaField field = schema.getFieldOrNull(name);
          if (field == null) {
            return;
          }
          Arrays.stream(Parser.values())
              .filter(parser -> parser.fieldType.isInstance(field.getType()))
              .findFirst()
              .filter(parser -> values.stream().anyMatch(value -> needsParsing(field, value)))
              .ifPresent(needed::add);
        });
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
   * Installs the parsers the sample values need for the schema in the configSet and removes the
   * other parsers the designer installed earlier.
   *
   * @param sampleValues the sample values of each field, as {@link
   *     SchemaSuggester#transposeDocs(List)} returns them
   * @return whether the configSet changed, so the collection using it needs a reload
   */
  boolean sync(String configSet, Map<String, List<Object>> sampleValues, IndexSchema schema)
      throws IOException {
    Set<Parser> needed = needed(sampleValues, schema);
    try (ZkSolrResourceLoader loader = configSetHelper.zkLoaderForConfigSet(configSet)) {
      // non-short-circuit, so both files are synced
      return syncOverlay(loader, needed) | syncParams(loader, needed);
    }
  }

  private static boolean syncOverlay(ZkSolrResourceLoader loader, Set<Parser> needed)
      throws IOException {
    ConfigOverlay overlay = SolrConfig.getConfigOverlay(loader);
    Map<String, Map<String, Object>> installed = overlay.getNamedPlugins(UPDATE_PROCESSOR);
    ConfigOverlay updated = overlay;
    boolean changed = false;
    for (Parser parser : Parser.values()) {
      Map<String, Object> current = installed.get(parser.processorName);
      if (needed.contains(parser)) {
        Map<String, Object> definition = parser.definition();
        if (!definition.equals(current)) {
          updated = updated.addNamedPlugin(definition, UPDATE_PROCESSOR);
          changed = true;
        }
      } else if (current != null) {
        updated = updated.deleteNamedPlugin(parser.processorName, UPDATE_PROCESSOR);
        changed = true;
      }
    }
    if (!changed) {
      return false;
    }
    ZkController.persistConfigResourceToZooKeeper(
        loader, overlay.getVersion(), ConfigOverlay.RESOURCE_NAME, updated.toByteArray(), true);
    return true;
  }

  private static boolean syncParams(ZkSolrResourceLoader loader, Set<Parser> needed)
      throws IOException {
    RequestParams params = RequestParams.getFreshRequestParams(loader, null);
    List<String> neededNames = needed.stream().map(parser -> parser.processorName).toList();
    RequestParams updated = params;
    boolean changed = false;
    for (String paramSetName : UPDATE_PARAM_SETS) {
      RequestParams.ParamSet paramSet = updated.getParams(paramSetName);
      Object current = paramSet == null ? null : paramSet.get().get(PROCESSOR_PARAM);
      String processorParam = processorParam(current, neededNames);
      if (!Objects.equals(processorParam, current)) {
        updated = updated.setParams(paramSetName, withProcessorParam(paramSet, processorParam));
        changed = true;
      }
    }
    if (!changed) {
      return false;
    }
    ZkController.persistConfigResourceToZooKeeper(
        loader, params.getZnodeVersion(), RequestParams.RESOURCE, updated.toByteArray(), true);
    return true;
  }

  /** The processor param with the designer's processors replaced by {@code neededNames}. */
  private static String processorParam(Object current, List<String> neededNames) {
    List<String> processors = new ArrayList<>(neededNames);
    if (current != null) {
      StrUtils.splitSmart(current.toString(), ',').stream()
          .map(String::trim)
          .filter(name -> !name.isEmpty() && !name.startsWith(NAME_PREFIX))
          .forEach(processors::add);
    }
    return processors.isEmpty() ? null : String.join(",", processors);
  }

  /** The param set with the processor param set to {@code processorParam}, or null if empty. */
  private static RequestParams.ParamSet withProcessorParam(
      RequestParams.ParamSet paramSet, String processorParam) {
    Map<String, Object> values =
        paramSet == null
            ? new LinkedHashMap<>()
            : Utils.convertToMap(paramSet, new LinkedHashMap<>());
    if (processorParam == null) {
      values.remove(PROCESSOR_PARAM);
    } else {
      values.put(PROCESSOR_PARAM, processorParam);
    }
    values.remove(""); // the version, bumped below as the Request Parameters API does
    if (values.isEmpty()) {
      return null;
    }
    long version = paramSet == null ? 0 : paramSet.getVersion() + 1;
    return RequestParams.createParamSet(values, version);
  }
}
