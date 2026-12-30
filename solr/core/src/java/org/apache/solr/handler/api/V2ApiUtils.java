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

package org.apache.solr.handler.api;

import static org.apache.solr.client.solrj.response.JavaBinResponseParser.JAVABIN_CONTENT_TYPE_V2;
import static org.apache.solr.common.params.CommonParams.WT;
import static org.apache.solr.handler.admin.api.ReplicationAPIBase.FILE_STREAM;

import com.fasterxml.jackson.annotation.JsonAnyGetter;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.solr.client.api.model.SolrJerseyResponse;
import org.apache.solr.client.api.util.ReflectWritable;
import org.apache.solr.common.MapWriter.EntryWriter;
import org.apache.solr.common.params.SolrParams;
import org.apache.solr.common.util.NamedList;
import org.apache.solr.common.util.SimpleOrderedMap;
import org.apache.solr.common.util.StrUtils;
import org.apache.solr.common.util.Utils;
import org.apache.solr.jersey.SolrJacksonMapper;
import org.apache.solr.response.PrometheusResponseWriter;
import org.apache.solr.response.RawResponseWriter;
import org.apache.solr.response.SolrQueryResponse;

/** Utilities helpful for common V2 API declaration tasks. */
public class V2ApiUtils {
  private V2ApiUtils() {
    /* Private ctor prevents instantiation */
  }

  /**
   * Describes the properties of a request that it should not have. Those with a null value are
   * ignored.
   *
   * @param where what the properties belong to, e.g. the name of a command
   * @param additional the properties that the request does not declare
   * @return the error message, or null if there are no unknown properties
   */
  public static String describeUnknownProperties(
      String where, Map<String, Object> additional, String... allowed) {
    // SolrJ sends unset fields as null, so a newer client may send properties unknown here
    final List<String> unknown =
        additional.entrySet().stream()
            .filter(e -> e.getValue() != null)
            .map(Map.Entry::getKey)
            .toList();
    if (unknown.isEmpty()) {
      return null;
    }
    final int last = allowed.length - 1;
    final String allowedNames =
        last == 0
            ? quoteAndJoin(List.of(allowed)) + " is"
            : quoteAndJoin(List.of(allowed).subList(0, last)) + " and '" + allowed[last] + "' are";
    return (unknown.size() == 1 ? "Unknown property " : "Unknown properties ")
        + quoteAndJoin(unknown)
        + " in '"
        + where
        + "': only "
        + allowedNames
        + " allowed";
  }

  private static String quoteAndJoin(Collection<String> names) {
    return names.stream().collect(Collectors.joining("', '", "'", "'"));
  }

  public static void flattenMapWithPrefix(
      Map<String, Object> toFlatten, Map<String, Object> destination, String additionalPrefix) {
    if (toFlatten == null || toFlatten.isEmpty() || destination == null) {
      return;
    }

    toFlatten.forEach((k, v) -> destination.put(additionalPrefix + k, v));
  }

  public static void flattenToCommaDelimitedString(
      Map<String, Object> destination, List<String> toFlatten, String newKey) {
    final String flattenedStr = String.join(",", toFlatten);
    destination.put(newKey, flattenedStr);
  }

  /**
   * Convert a JacksonReflectMapWriter (typically a {@link SolrJerseyResponse}) into the NamedList
   * on a SolrQueryResponse, omitting the response header
   *
   * @param rsp the response to attach the resulting NamedList to
   * @param mw the input object to be converted into a NamedList
   */
  public static void squashIntoSolrResponseWithoutHeader(SolrQueryResponse rsp, Object mw) {
    squashObjectIntoNamedList(rsp.getValues(), mw, true);
  }

  /**
   * Convert a JacksonReflectMapWriter (typically a {@link SolrJerseyResponse}) into the NamedList
   * on a SolrQueryResponse, including the response header
   *
   * @param rsp the response to attach the resulting NamedList to
   * @param mw the input object to be converted into a NamedList
   */
  public static void squashIntoSolrResponseWithHeader(SolrQueryResponse rsp, Object mw) {
    squashObjectIntoNamedList(rsp.getValues(), mw, false);
  }

  public static void squashIntoNamedList(NamedList<Object> destination, Object mw) {
    squashObjectIntoNamedList(destination, mw, false);
  }

  public static void squashIntoNamedListWithoutHeader(
      NamedList<Object> destination, Object toSquash) {
    squashObjectIntoNamedList(destination, toSquash, true);
  }

  public static String getMediaTypeFromWtParam(SolrParams params, String defaultMediaType) {
    final String wtParam = params.get(WT);
    if (StrUtils.isBlank(wtParam)) return defaultMediaType;

    // The only currently-supported response-formats for JAX-RS v2 endpoints.
    switch (wtParam) {
      case "json":
        return "application/json";
      case "xml":
        return "application/xml";
      case "javabin":
        return JAVABIN_CONTENT_TYPE_V2;
      case FILE_STREAM:
        return RawResponseWriter.CONTENT_TYPE;
      case "prometheus":
        return PrometheusResponseWriter.CONTENT_TYPE_PROMETHEUS;
      case "openmetrics":
        return PrometheusResponseWriter.CONTENT_TYPE_OPEN_METRICS;
      default:
        return defaultMediaType;
    }
  }

  public static void squashObjectIntoNamedList(
      NamedList<Object> destination, Object o, boolean trimHeader) {
    squashObjectIntoNamedList(destination, o, trimHeader, false);
  }

  /**
   * Like {@link #squashObjectIntoNamedList(NamedList, Object, boolean)}, but optionally renders
   * {@code Boolean} and {@code Date} leaf values as their legacy String form ("true"/"false" and
   * {@link Date#toString()}).
   *
   * <p>Use only when a V1 API must preserve legacy String-typed fields that the same data now
   * exposes as properly-typed values on its v2 response POJO - see {@code
   * ReplicationHandler#getReplicationDetails}, whose {@code isLeader}/{@code isFollower} and
   * follower dates have always been Strings in the V1 {@code command=details} response.
   */
  public static void squashObjectIntoNamedList(
      NamedList<Object> destination, Object o, boolean trimHeader, boolean legacyV1Strings) {
    final var ew =
        new EntryWriter() {
          @Override
          public EntryWriter put(CharSequence key, Object value) {
            var kStr = key.toString();
            if (trimHeader && kStr.equals("responseHeader")) {
              return null;
            }
            destination.add(kStr, convertReflectWriteableValue(value, legacyV1Strings));
            return this; // returning "this" means we can't use a lambda :-(
          }
        };
    Utils.reflectWrite(
        ew,
        o,
        // TODO Should we be lenient here and accept both the Jackson and our homegrown annotation?
        field -> field.getAnnotation(JsonProperty.class) != null,
        JsonAnyGetter.class,
        field -> {
          final JsonProperty prop = field.getAnnotation(JsonProperty.class);
          return prop.value().isEmpty() ? field.getName() : prop.value();
        });
  }

  private static Object convertReflectWriteableValue(Object value, boolean legacyV1Strings) {
    if (legacyV1Strings && (value instanceof Boolean || value instanceof Date)) {
      return value.toString();
    }
    if (value instanceof Enum<?> e) {
      return SolrJacksonMapper.getObjectMapper().convertValue(e, Object.class);
    }
    if (value instanceof ReflectWritable) {
      NamedList<Object> result = new SimpleOrderedMap<>();
      squashObjectIntoNamedList(result, value, true, legacyV1Strings);
      return result;
    }
    if (value instanceof List<?> list) {
      List<Object> objects = new ArrayList<>(list.size());
      for (Object item : list) {
        objects.add(convertReflectWriteableValue(item, legacyV1Strings));
      }
      return objects;
    }
    return value;
  }
}
