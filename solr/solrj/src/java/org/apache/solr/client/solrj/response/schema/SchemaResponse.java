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
package org.apache.solr.client.solrj.response.schema;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.solr.client.solrj.request.schema.AnalyzerDefinition;
import org.apache.solr.client.solrj.request.schema.FieldTypeDefinition;
import org.apache.solr.client.solrj.request.schema.SchemaRequest.Fields;
import org.apache.solr.client.solrj.response.SolrResponseBase;
import org.apache.solr.common.schema.SchemaMetadataValidator;
import org.apache.solr.common.schema.SchemaMetadataVocabulary;
import org.apache.solr.common.util.NamedList;
import org.apache.solr.common.util.SimpleOrderedMap;

/**
 * This class is used to wrap the response messages retrieved from Solr Schema API.
 *
 * @see <a href="https://solr.apache.org/guide/solr/latest/indexing-guide/schema-api.html">Solr
 *     Schema API</a>
 * @since solr 5.3
 */
public class SchemaResponse extends SolrResponseBase {
  private SchemaRepresentation schemaRepresentation;

  /**
   * Returns the metadata of a field or dynamic field, as found under {@code meta} in an attribute
   * map from this class, e.g. from {@link FieldResponse#getField()}.
   *
   * <p>Solr returns metadata only to requests that ask for it, see {@link
   * Fields#setIncludeMetadata(boolean)}. Values are strings, numbers, booleans, {@code null}, maps
   * and lists. The returned map and the collections in it can be changed, for example before
   * sending the attributes back in a replace request.
   *
   * <p>The Java type of a number is not stable. It depends on the response format, and metadata
   * that is sent back is stored by size: a {@code Float} read from a schema file comes back from a
   * replace as a {@code Double}, and a {@code Long} that fits in an {@code Integer} as an {@code
   * Integer}. Read numbers through {@link Number}.
   *
   * <p>Solr drops an entry with a {@code null} value from metadata that is sent to it. To change
   * other attributes and keep such an entry, remove {@code meta} from the attributes before the
   * replace: a replace without {@code meta} keeps the metadata.
   *
   * <p>When the request had {@code showSolrMetadata=true}, a field that Solr uses itself also has
   * the derived key {@link SchemaMetadataVocabulary#SOLR_ROLE} and, unless it is the {@code
   * uniqueKey} field, {@link SchemaMetadataVocabulary#SOLR_INTERNAL}, and the target of a copyField
   * rule has {@link SchemaMetadataVocabulary#SOLR_COPIED_FROM}. A field with an enum type has
   * {@link SchemaMetadataVocabulary#SOLR_ENUM_VALUES}, or {@link
   * SchemaMetadataVocabulary#SOLR_ENUM_VALUES_PARTIAL} if the enum is too long to list. Solr never
   * stores them, and drops them when they are sent back unchanged.
   *
   * @param attributes the attributes of a field or dynamic field
   * @return the metadata, or null if the attributes have none
   */
  @SuppressWarnings("unchecked")
  public static Map<String, Object> getMetadata(Map<String, Object> attributes) {
    return attributes != null && attributes.get(SchemaMetadataValidator.META) instanceof Map<?, ?> m
        ? (Map<String, Object>) m
        : null;
  }

  /** The attributes of a field or dynamic field: the scalar values and the metadata. */
  private static Map<String, Object> extractFieldAttributeMap(NamedList<Object> namedList) {
    Map<String, Object> result = new LinkedHashMap<>(extractAttributeMap(namedList));
    Map<String, Object> metadata = extractMetadata(namedList.get(SchemaMetadataValidator.META));
    if (metadata != null) {
      result.put(SchemaMetadataValidator.META, metadata);
    }
    return result;
  }

  /**
   * Converts a {@code meta} value to plain maps and lists. Returns null if there is none, or if the
   * value is not metadata but a plain attribute that happens to have this name.
   */
  @SuppressWarnings("unchecked")
  private static Map<String, Object> extractMetadata(Object meta) {
    return meta instanceof NamedList<?> || meta instanceof Map<?, ?>
        ? (Map<String, Object>) toPlainValue(meta)
        : null;
  }

  private static Object toPlainValue(Object value) {
    if (value instanceof NamedList<?> namedList) {
      Map<String, Object> result = new LinkedHashMap<>();
      namedList.forEach((name, val) -> result.put(name, toPlainValue(val)));
      return result;
    } else if (value instanceof Map<?, ?> map) {
      Map<String, Object> result = new LinkedHashMap<>();
      map.forEach((name, val) -> result.put(String.valueOf(name), toPlainValue(val)));
      return result;
    } else if (value instanceof List<?> list) {
      List<Object> result = new ArrayList<>(list.size());
      list.forEach(val -> result.add(toPlainValue(val)));
      return result;
    }
    return value;
  }

  private static <T> Map<String, T> extractAttributeMap(NamedList<T> namedList) {
    if (namedList == null) return null;
    LinkedHashMap<String, T> result = new LinkedHashMap<>();
    namedList.forEach(
        (name, val) -> {
          if (!(val instanceof NamedList) && !(val instanceof List)) {
            result.put(name, val);
          }
        });

    return result;
  }

  @SuppressWarnings("unchecked")
  private static AnalyzerDefinition createAnalyzerDefinition(NamedList<Object> analyzerNamedList) {
    AnalyzerDefinition analyzerDefinition = new AnalyzerDefinition();
    Map<String, Object> analyzerAttributes = extractAttributeMap(analyzerNamedList);
    analyzerDefinition.setAttributes(analyzerAttributes);
    List<NamedList<Object>> charFiltersList =
        (List<NamedList<Object>>) analyzerNamedList.get("charFilters");
    if (charFiltersList != null) {
      List<Map<String, Object>> charFiltersAttributesList = new ArrayList<>();
      for (NamedList<Object> charFilterNamedList : charFiltersList) {
        Map<String, Object> charFilterAttributes = extractAttributeMap(charFilterNamedList);
        charFiltersAttributesList.add(charFilterAttributes);
      }
      analyzerDefinition.setCharFilters(charFiltersAttributesList);
    }
    NamedList<Object> tokenizerNamedList = (NamedList<Object>) analyzerNamedList.get("tokenizer");
    if (tokenizerNamedList != null) {
      Map<String, Object> tokenizerAttributes = extractAttributeMap(tokenizerNamedList);
      analyzerDefinition.setTokenizer(tokenizerAttributes);
    }
    List<NamedList<Object>> filtersList =
        (List<NamedList<Object>>) analyzerNamedList.get("filters");
    List<Map<String, Object>> filtersAttributesList = new ArrayList<>();
    if (filtersList != null) {
      for (NamedList<Object> filterNamedList : filtersList) {
        Map<String, Object> filterAttributes = extractAttributeMap(filterNamedList);
        filtersAttributesList.add(filterAttributes);
      }
      analyzerDefinition.setFilters(filtersAttributesList);
    }

    return analyzerDefinition;
  }

  private static FieldTypeDefinition createFieldTypeDefinition(
      NamedList<Object> fieldTypeNamedList) {
    FieldTypeDefinition fieldTypeDefinition = new FieldTypeDefinition();
    fillFieldTypeDefinition(fieldTypeDefinition, fieldTypeNamedList);
    return fieldTypeDefinition;
  }

  @SuppressWarnings("unchecked")
  private static FieldTypeRepresentation createFieldTypeRepresentation(
      NamedList<Object> fieldTypeNamedList) {
    FieldTypeRepresentation fieldTypeRepresentation = new FieldTypeRepresentation();
    fillFieldTypeDefinition(fieldTypeRepresentation, fieldTypeNamedList);
    List<String> fields = (List<String>) fieldTypeNamedList.get("fields");
    if (fields != null) fieldTypeRepresentation.setFields(fields);
    List<String> dynamicFields = (List<String>) fieldTypeNamedList.get("dynamicFields");
    if (dynamicFields != null) fieldTypeRepresentation.setDynamicFields(dynamicFields);
    return fieldTypeRepresentation;
  }

  @SuppressWarnings("unchecked")
  private static void fillFieldTypeDefinition(
      FieldTypeDefinition fieldTypeDefinition, NamedList<Object> fieldTypeNamedList) {
    Map<String, Object> fieldTypeAttributes = extractAttributeMap(fieldTypeNamedList);
    Map<String, Object> metadata =
        extractMetadata(fieldTypeNamedList.get(SchemaMetadataValidator.META));
    if (metadata != null) {
      fieldTypeAttributes.remove(SchemaMetadataValidator.META);
    }
    fieldTypeDefinition.setAttributes(fieldTypeAttributes);
    fieldTypeDefinition.setMetadata(metadata);
    NamedList<Object> analyzerNamedList = (NamedList<Object>) fieldTypeNamedList.get("analyzer");
    if (analyzerNamedList != null) {
      AnalyzerDefinition analyzerDefinition = createAnalyzerDefinition(analyzerNamedList);
      fieldTypeDefinition.setAnalyzer(analyzerDefinition);
    }
    NamedList<Object> indexAnalyzerNamedList =
        (NamedList<Object>) fieldTypeNamedList.get("indexAnalyzer");
    if (indexAnalyzerNamedList != null) {
      AnalyzerDefinition indexAnalyzerDefinition = createAnalyzerDefinition(indexAnalyzerNamedList);
      fieldTypeDefinition.setIndexAnalyzer(indexAnalyzerDefinition);
    }
    NamedList<Object> queryAnalyzerNamedList =
        (NamedList<Object>) fieldTypeNamedList.get("queryAnalyzer");
    if (queryAnalyzerNamedList != null) {
      AnalyzerDefinition queryAnalyzerDefinition = createAnalyzerDefinition(queryAnalyzerNamedList);
      fieldTypeDefinition.setQueryAnalyzer(queryAnalyzerDefinition);
    }
    NamedList<Object> multiTermAnalyzerNamedList =
        (NamedList<Object>) fieldTypeNamedList.get("multiTermAnalyzer");
    if (multiTermAnalyzerNamedList != null) {
      AnalyzerDefinition multiTermAnalyzerDefinition =
          createAnalyzerDefinition(multiTermAnalyzerNamedList);
      fieldTypeDefinition.setMultiTermAnalyzer(multiTermAnalyzerDefinition);
    }
    NamedList<Object> similarityNamedList =
        (NamedList<Object>) fieldTypeNamedList.get("similarity");
    if (similarityNamedList != null) {
      Map<String, Object> similarityAttributes = extractAttributeMap(similarityNamedList);
      fieldTypeDefinition.setSimilarity(similarityAttributes);
    }
  }

  private static SchemaRepresentation createSchemaConfiguration(
      @SuppressWarnings({"rawtypes"}) Map schemaObj) {
    SchemaRepresentation schemaRepresentation = new SchemaRepresentation();
    schemaRepresentation.setName(getSchemaName(schemaObj));
    schemaRepresentation.setVersion(getSchemaVersion(schemaObj));
    schemaRepresentation.setUniqueKey(getSchemaUniqueKey(schemaObj));
    schemaRepresentation.setSimilarity(getSimilarity(schemaObj));
    schemaRepresentation.setFields(getFields(schemaObj));
    schemaRepresentation.setDynamicFields(getDynamicFields(schemaObj));
    schemaRepresentation.setFieldTypes(getFieldTypeDefinitions(schemaObj));
    schemaRepresentation.setCopyFields(getCopyFields(schemaObj));
    schemaRepresentation.setMetadata(extractMetadata(schemaObj.get(SchemaMetadataValidator.META)));
    return schemaRepresentation;
  }

  private static String getSchemaName(@SuppressWarnings({"rawtypes"}) Map schemaNamedList) {
    return (String) schemaNamedList.get("name");
  }

  private static Float getSchemaVersion(@SuppressWarnings({"rawtypes"}) Map schemaNamedList) {
    Object v = schemaNamedList.get("version");
    return v == null ? null : ((Number) v).floatValue();
  }

  private static String getSchemaUniqueKey(@SuppressWarnings({"rawtypes"}) Map schemaNamedList) {
    return (String) schemaNamedList.get("uniqueKey");
  }

  private static Map<String, Object> getSimilarity(
      @SuppressWarnings({"rawtypes"}) Map schemaNamedList) {
    @SuppressWarnings({"unchecked"})
    NamedList<Object> similarityNamedList = (NamedList<Object>) schemaNamedList.get("similarity");
    Map<String, Object> similarity = null;
    if (similarityNamedList != null) similarity = extractAttributeMap(similarityNamedList);
    return similarity;
  }

  @SuppressWarnings("unchecked")
  private static List<Map<String, Object>> getFields(
      @SuppressWarnings({"rawtypes"}) Map schemaNamedList) {
    List<Map<String, Object>> fieldsAttributes = new ArrayList<>();
    List<NamedList<Object>> fieldsResponse =
        (List<NamedList<Object>>) schemaNamedList.get("fields");
    for (NamedList<Object> fieldNamedList : fieldsResponse) {
      fieldsAttributes.add(extractFieldAttributeMap(fieldNamedList));
    }

    return fieldsAttributes;
  }

  @SuppressWarnings("unchecked")
  private static List<Map<String, Object>> getDynamicFields(
      @SuppressWarnings({"rawtypes"}) Map schemaNamedList) {
    List<Map<String, Object>> dynamicFieldsAttributes = new ArrayList<>();
    List<NamedList<Object>> dynamicFieldsResponse =
        (List<NamedList<Object>>) schemaNamedList.get("dynamicFields");
    for (NamedList<Object> fieldNamedList : dynamicFieldsResponse) {
      dynamicFieldsAttributes.add(extractFieldAttributeMap(fieldNamedList));
    }

    return dynamicFieldsAttributes;
  }

  @SuppressWarnings("unchecked")
  private static List<Map<String, Object>> getCopyFields(
      @SuppressWarnings({"rawtypes"}) Map schemaNamedList) {
    List<Map<String, Object>> copyFieldsAttributes = new ArrayList<>();
    List<NamedList<Object>> copyFieldsResponse =
        (List<NamedList<Object>>) schemaNamedList.get("copyFields");
    for (NamedList<Object> copyFieldNamedList : copyFieldsResponse) {
      Map<String, Object> copyFieldAttributes =
          new LinkedHashMap<>(extractAttributeMap(copyFieldNamedList));
      copyFieldsAttributes.add(copyFieldAttributes);
    }

    return copyFieldsAttributes;
  }

  @SuppressWarnings("unchecked")
  private static List<FieldTypeDefinition> getFieldTypeDefinitions(
      @SuppressWarnings({"rawtypes"}) Map schemaNamedList) {
    List<FieldTypeDefinition> fieldTypeDefinitions = new ArrayList<>();
    List<NamedList<Object>> fieldsResponse =
        (List<NamedList<Object>>) schemaNamedList.get("fieldTypes");
    for (NamedList<Object> fieldNamedList : fieldsResponse) {
      FieldTypeDefinition fieldTypeDefinition = createFieldTypeDefinition(fieldNamedList);
      fieldTypeDefinitions.add(fieldTypeDefinition);
    }

    return fieldTypeDefinitions;
  }

  @SuppressWarnings("unchecked")
  private static List<FieldTypeRepresentation> getFieldTypeRepresentations(
      @SuppressWarnings({"rawtypes"}) Map schemaNamedList) {
    List<FieldTypeRepresentation> fieldTypeRepresentations = new ArrayList<>();
    List<NamedList<Object>> fieldsResponse =
        (List<NamedList<Object>>) schemaNamedList.get("fieldTypes");
    for (NamedList<Object> fieldNamedList : fieldsResponse) {
      FieldTypeRepresentation fieldTypeRepresentation =
          createFieldTypeRepresentation(fieldNamedList);
      fieldTypeRepresentations.add(fieldTypeRepresentation);
    }

    return fieldTypeRepresentations;
  }

  @Override
  public void setResponse(NamedList<Object> response) {
    super.setResponse(response);

    @SuppressWarnings({"rawtypes"})
    Map schemaObj = (Map) response.get("schema");
    schemaRepresentation = createSchemaConfiguration(schemaObj);
  }

  public SchemaRepresentation getSchemaRepresentation() {
    return schemaRepresentation;
  }

  public static class SchemaNameResponse extends SolrResponseBase {
    private String schemaName;

    @Override
    public void setResponse(NamedList<Object> response) {
      super.setResponse(response);

      schemaName = SchemaResponse.getSchemaName(new SimpleOrderedMap<>(response));
    }

    public String getSchemaName() {
      return schemaName;
    }
  }

  public static class SchemaVersionResponse extends SolrResponseBase {
    private float schemaVersion;

    @Override
    public void setResponse(NamedList<Object> response) {
      super.setResponse(response);

      schemaVersion = SchemaResponse.getSchemaVersion(new SimpleOrderedMap<>(response));
    }

    public float getSchemaVersion() {
      return schemaVersion;
    }
  }

  public static class FieldResponse extends SolrResponseBase {
    Map<String, Object> field = new LinkedHashMap<>();

    @Override
    @SuppressWarnings("unchecked")
    public void setResponse(NamedList<Object> response) {
      super.setResponse(response);

      NamedList<Object> fieldResponse = (NamedList<Object>) response.get("field");
      field.putAll(extractFieldAttributeMap(fieldResponse));
    }

    public Map<String, Object> getField() {
      return field;
    }
  }

  public static class FieldsResponse extends SolrResponseBase {
    List<Map<String, Object>> fields;

    @Override
    public void setResponse(NamedList<Object> response) {
      super.setResponse(response);

      fields = SchemaResponse.getFields(new SimpleOrderedMap<>(response));
    }

    public List<Map<String, Object>> getFields() {
      return fields;
    }
  }

  public static class DynamicFieldResponse extends SolrResponseBase {
    Map<String, Object> dynamicField = new LinkedHashMap<>();

    @Override
    @SuppressWarnings("unchecked")
    public void setResponse(NamedList<Object> response) {
      super.setResponse(response);

      NamedList<Object> dynamicFieldResponse = (NamedList<Object>) response.get("dynamicField");
      dynamicField.putAll(extractFieldAttributeMap(dynamicFieldResponse));
    }

    public Map<String, Object> getDynamicField() {
      return dynamicField;
    }
  }

  public static class DynamicFieldsResponse extends SolrResponseBase {
    List<Map<String, Object>> dynamicFields;

    @Override
    public void setResponse(NamedList<Object> response) {
      super.setResponse(response);

      dynamicFields = SchemaResponse.getDynamicFields(response.asMap(3));
    }

    public List<Map<String, Object>> getDynamicFields() {
      return dynamicFields;
    }
  }

  public static class UniqueKeyResponse extends SolrResponseBase {
    private String uniqueKey;

    @Override
    public void setResponse(NamedList<Object> response) {
      super.setResponse(response);

      uniqueKey = SchemaResponse.getSchemaUniqueKey(new SimpleOrderedMap<>(response));
    }

    public String getUniqueKey() {
      return uniqueKey;
    }
  }

  public static class GlobalSimilarityResponse extends SolrResponseBase {
    Map<String, Object> similarity;

    @Override
    public void setResponse(NamedList<Object> response) {
      super.setResponse(response);

      similarity = SchemaResponse.getSimilarity(new SimpleOrderedMap<>(response));
    }

    public Map<String, Object> getSimilarity() {
      return similarity;
    }
  }

  public static class CopyFieldsResponse extends SolrResponseBase {
    List<Map<String, Object>> copyFields;

    @Override
    public void setResponse(NamedList<Object> response) {
      super.setResponse(response);

      copyFields = SchemaResponse.getCopyFields(new SimpleOrderedMap<>(response));
    }

    public List<Map<String, Object>> getCopyFields() {
      return copyFields;
    }
  }

  public static class FieldTypeResponse extends SolrResponseBase {
    private FieldTypeRepresentation fieldType;

    @Override
    @SuppressWarnings("unchecked")
    public void setResponse(NamedList<Object> response) {
      super.setResponse(response);

      NamedList<Object> fieldTypeNamedList = (NamedList<Object>) response.get("fieldType");
      fieldType = createFieldTypeRepresentation(fieldTypeNamedList);
    }

    public FieldTypeRepresentation getFieldType() {
      return fieldType;
    }
  }

  public static class FieldTypesResponse extends SolrResponseBase {
    List<FieldTypeRepresentation> fieldTypes;

    @Override
    public void setResponse(NamedList<Object> response) {
      super.setResponse(response);

      fieldTypes = SchemaResponse.getFieldTypeRepresentations(new SimpleOrderedMap<>(response));
    }

    public List<FieldTypeRepresentation> getFieldTypes() {
      return fieldTypes;
    }
  }

  public static class UpdateResponse extends SolrResponseBase {
    @Override
    public void setResponse(NamedList<Object> response) {
      super.setResponse(response);
    }

    /**
     * Whether the change requires existing documents to be reindexed, as far as Solr reports it.
     *
     * @return {@code false} if the request changed nothing but metadata; null otherwise, which says
     *     nothing either way
     */
    public Boolean getReindexRequired() {
      NamedList<?> header = getResponseHeader();
      return header == null ? null : (Boolean) header.get("reindexRequired");
    }
  }
}
