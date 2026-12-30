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

package org.apache.solr.handler.admin.api;

import jakarta.inject.Inject;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import org.apache.solr.api.JerseyResource;
import org.apache.solr.client.api.endpoint.GetSchemaApi;
import org.apache.solr.client.api.model.SchemaGetDynamicFieldInfoResponse;
import org.apache.solr.client.api.model.SchemaGetFieldInfoResponse;
import org.apache.solr.client.api.model.SchemaGetFieldTypeInfoResponse;
import org.apache.solr.client.api.model.SchemaListCopyFieldsResponse;
import org.apache.solr.client.api.model.SchemaListDynamicFieldsResponse;
import org.apache.solr.client.api.model.SchemaListFieldTypesResponse;
import org.apache.solr.client.api.model.SchemaListFieldsResponse;
import org.apache.solr.common.MapWriter;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.cloud.SolrClassLoader;
import org.apache.solr.common.params.CommonParams;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.common.params.SolrParams;
import org.apache.solr.common.util.NamedList;
import org.apache.solr.common.util.SimpleOrderedMap;
import org.apache.solr.core.PluginInfo;
import org.apache.solr.jersey.PermissionName;
import org.apache.solr.pkg.PackageListeningClassLoader;
import org.apache.solr.schema.IndexSchema;
import org.apache.solr.schema.SchemaMetadata;
import org.apache.solr.security.PermissionNameProvider;

/**
 * <code>GetSchemaFieldAPI</code> contains the V2 APIs for all field related endpoint which are
 *
 * <ul>
 *   <li>/fields
 *   <li>/fields/{fieldName}
 *   <li>/copyfields
 *   <li>/copyfields/{sourceField}
 *   <li>/dynamicfields
 *   <li>/dynamicfields/{dynamicFieldName}
 *   <li>/fieldtypes
 *   <li>/fieldtypes/{fieldTypeName}
 * </ul>
 */
public class GetSchemaField extends JerseyResource implements GetSchemaApi.Fields {

  /** Response header key for the list of warnings about a request. */
  public static final String WARNINGS = "warnings";

  private static final String INCLUDE_DYNAMIC = "includeDynamic";

  private static final Pattern FIELD_LIST_SEPARATOR = Pattern.compile("[,\\s]");

  private final IndexSchema indexSchema;
  private final SolrParams params;

  // TODO Stop using SolrParams here and instead give API methods parameters representing only those
  // query-params that they support
  @Inject
  public GetSchemaField(IndexSchema indexSchema, SolrParams params) {
    this.indexSchema = indexSchema;
    this.params = params;
  }

  @Override
  @PermissionName(PermissionNameProvider.Name.SCHEMA_READ_PERM)
  public SchemaListFieldsResponse listSchemaFields(
      Boolean includeMetadata, Boolean showSolrMetadata) {
    SchemaListFieldsResponse response = instantiateJerseyResponse(SchemaListFieldsResponse.class);
    final String realName = "fields";

    response.fields =
        listAllFieldsOfType(realName, withMetadataArgs(includeMetadata, showSolrMetadata));

    return response;
  }

  @Override
  @PermissionName(PermissionNameProvider.Name.SCHEMA_READ_PERM)
  public SchemaGetFieldInfoResponse getFieldInfo(
      String fieldName, Boolean includeDynamic, Boolean includeMetadata, Boolean showSolrMetadata) {
    if (fieldName == null) {
      throw new SolrException(SolrException.ErrorCode.BAD_REQUEST, "Field name must not be null");
    }
    SchemaGetFieldInfoResponse response =
        instantiateJerseyResponse(SchemaGetFieldInfoResponse.class);
    final String realName = "fields";

    final var fieldParams =
        withNameAsFieldList(fieldName, withMetadataArgs(includeMetadata, showSolrMetadata));
    if (includeDynamic != null) {
      requireTrueOrFalse(INCLUDE_DYNAMIC);
      fieldParams.set(INCLUDE_DYNAMIC, includeDynamic);
    }
    String warning = null;
    if (isSplitAsFieldList(fieldName)) {
      // without 'fl', includeDynamic would add every dynamic field instead of matching the name
      fieldParams.set(INCLUDE_DYNAMIC, false);
      warning =
          "Field name ["
              + fieldName
              + "] contains a comma or whitespace, so 'fl' was dropped and 'includeDynamic'"
              + " can't match it";
    }

    SimpleOrderedMap<Object> fieldInfo = retrieveFieldInfoOfType(realName, fieldName, fieldParams);
    if (fieldInfo != null) {
      response.fieldInfo = fieldInfo;
      appendWarnings(response.responseHeader.unknownProperties(), warning);
      return response;
    }
    throw notFound("No such field [" + fieldName + "]", warning);
  }

  @Override
  @PermissionName(PermissionNameProvider.Name.SCHEMA_READ_PERM)
  public SchemaListCopyFieldsResponse listCopyFields() {
    SchemaListCopyFieldsResponse response =
        instantiateJerseyResponse(SchemaListCopyFieldsResponse.class);
    final String realName = "copyfields";

    response.copyFields = listAllFieldsOfType(realName, params);

    return response;
  }

  @Override
  @PermissionName(PermissionNameProvider.Name.SCHEMA_READ_PERM)
  public SchemaListCopyFieldsResponse listCopyFieldsBySource(String sourceField) {
    SchemaListCopyFieldsResponse response =
        instantiateJerseyResponse(SchemaListCopyFieldsResponse.class);

    response.copyFields =
        List.copyOf(indexSchema.getCopyFieldProperties(false, Set.of(sourceField), null));

    return response;
  }

  @Override
  @PermissionName(PermissionNameProvider.Name.SCHEMA_READ_PERM)
  public SchemaListDynamicFieldsResponse listDynamicFields(
      Boolean includeMetadata, Boolean showSolrMetadata) {
    SchemaListDynamicFieldsResponse response =
        instantiateJerseyResponse(SchemaListDynamicFieldsResponse.class);
    final String realName = "dynamicfields";

    response.dynamicFields =
        listAllFieldsOfType(realName, withMetadataArgs(includeMetadata, showSolrMetadata));

    return response;
  }

  @Override
  @PermissionName(PermissionNameProvider.Name.SCHEMA_READ_PERM)
  public SchemaGetDynamicFieldInfoResponse getDynamicFieldInfo(
      String dynamicFieldName, Boolean includeMetadata, Boolean showSolrMetadata) {
    if (dynamicFieldName == null) {
      throw new SolrException(
          SolrException.ErrorCode.BAD_REQUEST, "Dynamic field name must not be null");
    }
    SchemaGetDynamicFieldInfoResponse response =
        instantiateJerseyResponse(SchemaGetDynamicFieldInfoResponse.class);
    final String realName = "dynamicfields";

    final String warning =
        isSplitAsFieldList(dynamicFieldName)
            ? "Dynamic field name ["
                + dynamicFieldName
                + "] contains a comma or whitespace, so 'fl' was dropped"
            : null;

    SimpleOrderedMap<Object> dynamicFieldInfo =
        retrieveFieldInfoOfType(
            realName,
            dynamicFieldName,
            withNameAsFieldList(
                dynamicFieldName, withMetadataArgs(includeMetadata, showSolrMetadata)));
    if (dynamicFieldInfo != null) {
      response.dynamicFieldInfo = dynamicFieldInfo;
      appendWarnings(response.responseHeader.unknownProperties(), warning);
      return response;
    }
    throw notFound("No such dynamic field [" + dynamicFieldName + "]", warning);
  }

  @Override
  @PermissionName(PermissionNameProvider.Name.SCHEMA_READ_PERM)
  public SchemaListFieldTypesResponse listSchemaFieldTypes(
      Boolean includeMetadata, Boolean showSolrMetadata) {
    SchemaListFieldTypesResponse response =
        instantiateJerseyResponse(SchemaListFieldTypesResponse.class);
    final String realName = "fieldtypes";

    response.fieldTypes =
        listAllFieldsOfType(realName, withMetadataArgs(includeMetadata, showSolrMetadata));

    return response;
  }

  @Override
  @PermissionName(PermissionNameProvider.Name.SCHEMA_READ_PERM)
  public SchemaGetFieldTypeInfoResponse getFieldTypeInfo(
      String fieldTypeName, Boolean includeMetadata, Boolean showSolrMetadata) {
    if (fieldTypeName == null) {
      throw new SolrException(
          SolrException.ErrorCode.BAD_REQUEST, "Field type name must not be null");
    }
    SchemaGetFieldTypeInfoResponse response =
        instantiateJerseyResponse(SchemaGetFieldTypeInfoResponse.class);

    final String realName = "fieldtypes";

    SimpleOrderedMap<Object> fieldTypeInfo =
        retrieveFieldInfoOfType(
            realName, fieldTypeName, withMetadataArgs(includeMetadata, showSolrMetadata));
    if (fieldTypeInfo != null) {
      response.fieldTypeInfo = fieldTypeInfo;
      return response;
    }
    throw new SolrException(
        SolrException.ErrorCode.NOT_FOUND, "No such field type [" + fieldTypeName + "]");
  }

  /**
   * Returns {@link #params} with the given metadata arguments, when non-null, taking precedence
   * over the same-named request parameters.
   */
  private SolrParams withMetadataArgs(Boolean includeMetadata, Boolean showSolrMetadata) {
    if (includeMetadata == null && showSolrMetadata == null) {
      return params;
    }
    final var overrides = new ModifiableSolrParams();
    if (includeMetadata != null) {
      overrides.set(SchemaMetadata.INCLUDE_METADATA, includeMetadata);
    }
    if (showSolrMetadata != null) {
      overrides.set(SchemaMetadata.SHOW_SOLR_METADATA, showSolrMetadata);
    }
    return SolrParams.wrapDefaults(overrides, params);
  }

  /**
   * Rejects a request parameter that has a value other than {@code true} or {@code false}. A typed
   * v2 parameter would otherwise read any other value as {@code false}, including the {@code on}
   * and {@code yes} that v1 reads as {@code true}.
   */
  private void requireTrueOrFalse(String name) {
    final String value = params.get(name);
    if (value != null && !"true".equalsIgnoreCase(value) && !"false".equalsIgnoreCase(value)) {
      throw new SolrException(
          SolrException.ErrorCode.BAD_REQUEST,
          "Invalid value [" + value + "] for '" + name + "', expected 'true' or 'false'");
    }
  }

  /**
   * Returns a copy of the given params with {@code fl} set to the name in the path, because {@link
   * IndexSchema} matches dynamic fields only for the names in {@code fl}. If the name contains a
   * comma or whitespace, {@code fl} is removed instead.
   */
  private static ModifiableSolrParams withNameAsFieldList(String name, SolrParams params) {
    final var result = new ModifiableSolrParams(params);
    if (isSplitAsFieldList(name)) {
      result.remove(CommonParams.FL);
    } else {
      result.set(CommonParams.FL, name);
    }
    return result;
  }

  /**
   * Returns true if the name contains a comma or whitespace. Such a name can't be passed in {@code
   * fl}, which is split on those characters.
   */
  private static boolean isSplitAsFieldList(String name) {
    return FIELD_LIST_SEPARATOR.matcher(name).find();
  }

  /**
   * Appends to the warnings already in a response header. Does nothing if either argument is null.
   *
   * @param warnings one warning or a collection of them
   */
  public static void appendWarnings(Map<String, Object> header, Object warnings) {
    if (header == null || warnings == null) {
      return;
    }
    final var merged = new ArrayList<Object>();
    for (Object value : new Object[] {header.get(WARNINGS), warnings}) {
      if (value instanceof Collection<?> collection) {
        merged.addAll(collection);
      } else if (value != null) {
        merged.add(value);
      }
    }
    header.put(WARNINGS, merged);
  }

  private static SolrException notFound(String message, String warning) {
    return new SolrException(
        SolrException.ErrorCode.NOT_FOUND, warning == null ? message : message + ". " + warning);
  }

  private List<Object> listAllFieldsOfType(String realName, SolrParams params) {
    String camelCaseRealName = IndexSchema.nameMapping.get(realName);
    Map<String, Object> propertyValues = indexSchema.getNamedPropertyValues(realName, params);
    @SuppressWarnings("unchecked")
    List<Object> list = (List<Object>) propertyValues.get(camelCaseRealName);
    if (params.getBool("meta", false)) {
      insertPackageInfo(list);
    }
    return list;
  }

  @SuppressWarnings("unchecked")
  private SimpleOrderedMap<Object> retrieveFieldInfoOfType(
      String realName, String fieldName, SolrParams params) {
    SimpleOrderedMap<Object> returnFieldInfo = null;
    String camelCaseRealName = IndexSchema.nameMapping.get(realName);
    Map<String, Object> propertyValues = indexSchema.getNamedPropertyValues(realName, params);
    Object o = propertyValues.get(camelCaseRealName);
    if (o instanceof List<?> list) {
      for (Object obj : list) {
        if (obj instanceof SimpleOrderedMap) {
          SimpleOrderedMap<Object> fieldInfo = (SimpleOrderedMap<Object>) obj;
          if (fieldName.equals(fieldInfo.get("name"))) {
            returnFieldInfo = fieldInfo;
            if (params.getBool("meta", false)) {
              insertPackageInfo(returnFieldInfo);
            }
            break;
          }
        }
      }
    }
    return returnFieldInfo;
  }

  /**
   * If a plugin is loaded from a package, the version of the package being used should be added to
   * the response
   */
  private void insertPackageInfo(Object o) {
    if (o instanceof List<?> l) {
      for (Object o1 : l) {
        if (o1 instanceof NamedList || o1 instanceof List) insertPackageInfo(o1);
      }

    } else if (o instanceof NamedList) {
      @SuppressWarnings("unchecked")
      NamedList<Object> nl = (NamedList<Object>) o;
      nl.forEach(
          (n, v) -> {
            // Metadata is free-form user data, not plugin configuration.
            if (SchemaMetadata.META.equals(n)) return;
            if (v instanceof NamedList || v instanceof List) insertPackageInfo(v);
          });
      Object v = nl.get("class");
      if (v instanceof String klas) {
        PluginInfo.ClassName parsedClassName = new PluginInfo.ClassName(klas);
        if (parsedClassName.pkg != null) {
          SolrClassLoader solrClassLoader = indexSchema.getSolrClassLoader();
          MapWriter mw =
              solrClassLoader instanceof PackageListeningClassLoader
                  ? ((PackageListeningClassLoader) solrClassLoader)
                      .getPackageVersion(parsedClassName)
                  : null;
          if (mw != null) nl.add("_packageinfo_", mw);
        }
      }
    }
  }
}
