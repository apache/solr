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

package org.apache.solr.common.util;

import com.fasterxml.jackson.annotation.JsonAnySetter;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.databind.JavaType;
import com.fasterxml.jackson.databind.type.TypeFactory;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.lang.reflect.Type;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.solr.common.annotation.JsonProperty;

/**
 * Creates a json schema from an annotated Java Object. This, by no means, is an exhaustive impl of
 * schema generation. We will expand the scope as we use more types
 *
 * <p>The schema of a class allows additional properties only if the class accepts them: it has a
 * Jackson {@link JsonAnySetter}, or {@link JsonIgnoreProperties} with {@code ignoreUnknown}.
 * Properties that {@link JsonIgnoreProperties} names are allowed too.
 */
public class JsonSchemaCreator {
  public static final Map<Class<?>, String> natives = new HashMap<>();

  static {
    natives.put(String.class, "string");
    natives.put(Integer.class, "integer");
    natives.put(int.class, "integer");
    natives.put(Long.class, "long");
    natives.put(long.class, "long");
    natives.put(Float.class, "number");
    natives.put(float.class, "number");
    natives.put(Double.class, "number");
    natives.put(double.class, "number");
    natives.put(Boolean.class, "boolean");
    natives.put(List.class, "array");
  }

  public static Map<String, Object> getSchema(Type t) {
    return createSchemaFromType(TypeFactory.defaultInstance().constructType(t));
  }

  private static Map<String, Object> createSchemaFromType(JavaType type) {
    Map<String, Object> map = new LinkedHashMap<>();
    Class<?> raw = type.getRawClass();
    if (natives.containsKey(raw)) {
      map.put("type", natives.get(raw));
      if (raw == List.class && type.hasGenericTypes()) {
        map.put("items", createSchemaFromType(type.getContentType()));
      }
    } else if (raw == Map.class && type.hasGenericTypes()) {
      map.put("type", "object");
      map.put("additionalProperties", true);
    } else if (!type.hasGenericTypes()) {
      createObjectSchema(type, map);
    }
    return map;
  }

  private static void createObjectSchema(JavaType type, Map<String, Object> map) {
    map.put("type", "object");
    Map<String, Object> props = new HashMap<>();
    map.put("properties", props);
    Set<String> required = new HashSet<>();
    boolean acceptsAny = false;
    JsonIgnoreProperties ignored = null;
    for (JavaType current = type;
        current != null && !current.isJavaLangObject();
        current = current.getSuperClass()) {
      Class<?> c = current.getRawClass();
      for (Field fld : c.getDeclaredFields()) {
        acceptsAny |= fld.isAnnotationPresent(JsonAnySetter.class);
        JsonProperty p = fld.getAnnotation(JsonProperty.class);
        if (p == null) continue;
        String name = p.value().isEmpty() ? fld.getName() : p.value();
        if (props.containsKey(name)) continue; // declared by a subclass
        JavaType fieldType =
            TypeFactory.defaultInstance()
                .resolveMemberType(fld.getGenericType(), current.getBindings());
        props.put(name, createSchemaFromType(fieldType));
        if (p.required()) required.add(name);
      }
      for (Method method : c.getDeclaredMethods()) {
        acceptsAny |= method.isAnnotationPresent(JsonAnySetter.class);
        JsonProperty p = method.getAnnotation(JsonProperty.class);
        if (p == null) continue;
        if (p.value().isEmpty()) {
          acceptsAny = true; // the name is derived by Jackson, so it can't be listed here
        } else {
          props.putIfAbsent(p.value(), new LinkedHashMap<>());
        }
      }
      if (ignored == null) {
        ignored = c.getAnnotation(JsonIgnoreProperties.class);
      }
    }
    if (ignored != null) {
      acceptsAny |= ignored.ignoreUnknown();
      // Ignored properties are valid, but not described: the class reads them by other means
      for (String name : ignored.value()) {
        props.putIfAbsent(name, new LinkedHashMap<>());
      }
    }
    if (!required.isEmpty()) map.put("required", new ArrayList<>(required));
    // A class that declares no properties isn't read property by property, e.g. Object or a Map
    map.put("additionalProperties", acceptsAny || props.isEmpty());
  }
}
