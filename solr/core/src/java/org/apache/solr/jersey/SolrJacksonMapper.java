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

package org.apache.solr.jersey;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializerProvider;
import com.fasterxml.jackson.databind.module.SimpleModule;
import com.fasterxml.jackson.databind.ser.std.StdSerializer;
import jakarta.ws.rs.ext.ContextResolver;
import jakarta.ws.rs.ext.Provider;
import java.io.IOException;
import java.util.Date;
import java.util.Map;
import org.apache.solr.common.util.NamedList;
import org.apache.solr.common.util.SimpleOrderedMap;

/** Customizes the ObjectMapper settings used for serialization/deserialization in Jersey */
@SuppressWarnings("rawtypes")
@Provider
public class SolrJacksonMapper implements ContextResolver<ObjectMapper> {

  private static final ObjectMapper objectMapper = createObjectMapper();

  @Override
  public ObjectMapper getContext(Class<?> type) {
    return objectMapper;
  }

  public static ObjectMapper getObjectMapper() {
    return objectMapper;
  }

  private static ObjectMapper createObjectMapper() {
    final SimpleModule customTypeModule = new SimpleModule();
    customTypeModule.addSerializer(new NamedListSerializer(NamedList.class));
    customTypeModule.addSerializer(new SimpleOrderedMapSerializer(SimpleOrderedMap.class));
    customTypeModule.addSerializer(new DateSerializer());

    return new ObjectMapper()
        // TODO Should failOnUnknown=false be made available on a "permissive" object mapper instead
        // of the "main" one?
        .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false)
        .configure(JsonParser.Feature.ALLOW_COMMENTS, true)
        .setSerializationInclusion(JsonInclude.Include.NON_NULL)
        .registerModule(customTypeModule);
  }

  public static class NamedListSerializer extends StdSerializer<NamedList> {

    public NamedListSerializer() {
      this(null);
    }

    public NamedListSerializer(Class<NamedList> nlClazz) {
      super(nlClazz);
    }

    @Override
    public void serialize(NamedList value, JsonGenerator gen, SerializerProvider provider)
        throws IOException {
      // SimpleOrderedMap goes through SimpleOrderedMapSerializer below instead. asMap(0) avoids
      // recursing into this same serializer for plain NamedLists.
      gen.writeObject(value.asMap(0));
    }
  }

  /**
   * Writes a {@link SimpleOrderedMap} out directly via its {@link Map} entries, without the copy
   * {@link NamedListSerializer} needs to dodge infinite recursion -- {@link SimpleOrderedMap} is
   * already a {@link Map}, so there is nothing to convert.
   */
  public static class SimpleOrderedMapSerializer extends StdSerializer<SimpleOrderedMap> {

    public SimpleOrderedMapSerializer() {
      this(null);
    }

    public SimpleOrderedMapSerializer(Class<SimpleOrderedMap> somClazz) {
      super(somClazz);
    }

    @Override
    @SuppressWarnings("unchecked")
    public void serialize(SimpleOrderedMap value, JsonGenerator gen, SerializerProvider provider)
        throws IOException {
      final Map<String, Object> map = (Map<String, Object>) value;
      gen.writeStartObject();
      for (Map.Entry<String, Object> entry : map.entrySet()) {
        // defaultSerializeField() doesn't honor NON_NULL inclusion itself -- skip nulls here.
        if (entry.getValue() != null) {
          provider.defaultSerializeField(entry.getKey(), entry.getValue(), gen);
        }
      }
      gen.writeEndObject();
    }
  }

  /**
   * Writes {@link Date} values as ISO-8601 UTC strings (e.g. {@code 2026-01-02T03:04:05.678Z}),
   * matching the format Solr's own response writers use.
   */
  public static class DateSerializer extends StdSerializer<Date> {

    public DateSerializer() {
      super(Date.class);
    }

    @Override
    public void serialize(Date value, JsonGenerator gen, SerializerProvider provider)
        throws IOException {
      gen.writeString(value.toInstant().toString());
    }
  }
}
