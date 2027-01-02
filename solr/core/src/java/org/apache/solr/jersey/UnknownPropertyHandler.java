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

package org.apache.solr.jersey;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.JsonDeserializer;
import com.fasterxml.jackson.databind.JsonMappingException;
import com.fasterxml.jackson.databind.deser.DeserializationProblemHandler;
import com.fasterxml.jackson.databind.exc.InvalidDefinitionException;
import com.fasterxml.jackson.databind.exc.UnrecognizedPropertyException;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.stream.Collectors;
import org.apache.solr.common.SolrException;

/**
 * Rejects request properties that the target class doesn't declare, unless they are null.
 *
 * <p>Null is accepted because SolrJ sends unset fields as null, so a newer client may send
 * properties that are unknown here. This is why {@code FAIL_ON_UNKNOWN_PROPERTIES} isn't used.
 */
public class UnknownPropertyHandler extends DeserializationProblemHandler {

  @Override
  public boolean handleUnknownProperty(
      DeserializationContext ctxt,
      JsonParser p,
      JsonDeserializer<?> deserializer,
      Object beanOrClass,
      String propertyName)
      throws IOException {
    if (p.currentToken() == JsonToken.VALUE_NULL) {
      return true;
    }
    final Collection<Object> known = new ArrayList<>();
    if (deserializer != null && deserializer.getKnownPropertyNames() != null) {
      known.addAll(deserializer.getKnownPropertyNames());
    }
    // Properties that the class has Jackson ignore are valid too, but read by other means
    final Class<?> type = beanOrClass instanceof Class<?> c ? c : beanOrClass.getClass();
    final var config = ctxt.getConfig();
    final var ignorals =
        config.getDefaultPropertyIgnorals(
            type, config.introspectClassAnnotations(type).getClassInfo());
    if (ignorals != null) {
      known.addAll(ignorals.getIgnored());
    }
    throw UnrecognizedPropertyException.from(p, beanOrClass, propertyName, known);
  }

  /**
   * Converts an error in the JSON of a request to a "bad request" that says what is wrong.
   *
   * @param where what was being read, e.g. the name of a command
   */
  public static SolrException toSolrException(JsonProcessingException e, String where) {
    if (e instanceof InvalidDefinitionException) {
      // The class that the request is read into is at fault, not the request
      return new SolrException(SolrException.ErrorCode.SERVER_ERROR, e);
    }
    final String message;
    if (e instanceof UnrecognizedPropertyException unknown) {
      message = describeUnknownProperty(unknown, where);
    } else if (e instanceof JsonMappingException mapping) {
      message =
          (mapping.getPath().isEmpty()
                  ? "Invalid content in " + where
                  : "Invalid value of '" + describePath(mapping) + "' in " + where)
              + ": "
              + e.getOriginalMessage();
    } else {
      message = "Invalid JSON in " + where + ": " + e.getOriginalMessage();
    }
    return new SolrException(SolrException.ErrorCode.BAD_REQUEST, message, e);
  }

  private static String describeUnknownProperty(UnrecognizedPropertyException e, String where) {
    final StringBuilder message =
        new StringBuilder("Unknown property '")
            .append(describePath(e))
            .append("' in ")
            .append(where);
    final Collection<Object> known = e.getKnownPropertyIds();
    if (known != null && !known.isEmpty()) {
      message
          .append(": known properties are ")
          .append(
              known.stream()
                  .map(name -> "'" + name + "'")
                  .sorted()
                  .collect(Collectors.joining(", ")));
    }
    return message.toString();
  }

  /** Returns the full path of the property, e.g. {@code router.feild} or {@code [1].levl}. */
  private static String describePath(JsonMappingException e) {
    final StringBuilder path = new StringBuilder();
    for (JsonMappingException.Reference ref : e.getPath()) {
      if (ref.getFieldName() == null) {
        path.append('[').append(ref.getIndex()).append(']');
      } else {
        path.append(path.isEmpty() ? "" : ".").append(ref.getFieldName());
      }
    }
    return path.toString();
  }
}
