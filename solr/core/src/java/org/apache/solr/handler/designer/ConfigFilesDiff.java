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

import static org.apache.solr.handler.designer.SchemaDesignerConstants.CONFIGOVERLAY_JSON;
import static org.apache.solr.handler.designer.SchemaDesignerConstants.DESIGNER_KEY;

import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import org.apache.solr.common.util.Utils;
import org.apache.solr.core.ConfigSetService;
import org.apache.solr.core.RequestParams;

/**
 * Diffs the JSON files that the Config and Request Parameters APIs maintain in a configSet: {@code
 * configoverlay.json} and {@code params.json}. Each difference is keyed by its path in the file,
 * such as {@code updateProcessor/schema-designer-parse-date}, under {@code added}, {@code removed}
 * or {@code updated}, where an update holds the old and new values.
 */
final class ConfigFilesDiff {

  /** The files, which the designer also keeps read-only since the Config APIs maintain them. */
  static final List<String> FILES = List.of(CONFIGOVERLAY_JSON, RequestParams.RESOURCE);

  private ConfigFilesDiff() {}

  /** The differences in each file from {@code sourceConfigSet} to {@code configSet}. */
  static Map<String, Object> diff(
      ConfigSetService service, String sourceConfigSet, String configSet) throws IOException {
    Map<String, Object> diffs = new LinkedHashMap<>();
    for (String file : FILES) {
      Map<String, Object> diff =
          diff(read(service, sourceConfigSet, file), read(service, configSet, file));
      if (!diff.isEmpty()) {
        diffs.put(file, diff);
      }
    }
    return diffs;
  }

  static Map<String, Object> diff(Map<?, ?> before, Map<?, ?> after) {
    Map<String, Map<String, Object>> diff = new LinkedHashMap<>();
    diff.put(ManagedSchemaDiff.ADDED_KEY_STRING, new TreeMap<>());
    diff.put(ManagedSchemaDiff.REMOVED_KEY_STRING, new TreeMap<>());
    diff.put(ManagedSchemaDiff.UPDATED_KEY_STRING, new TreeMap<>());
    collect("", before, after, diff);
    diff.values().removeIf(Map::isEmpty);
    return new LinkedHashMap<String, Object>(diff);
  }

  private static void collect(
      String path, Map<?, ?> before, Map<?, ?> after, Map<String, Map<String, Object>> diff) {
    Set<Object> keys = new LinkedHashSet<>(before.keySet());
    keys.addAll(after.keySet());
    for (Object key : keys) {
      String keyPath = path.isEmpty() ? String.valueOf(key) : path + "/" + key;
      Object oldValue = before.get(key);
      Object newValue = after.get(key);
      if (isEntryGroup(keyPath)) {
        // report each entry on its own, whether or not the group exists on the other side
        oldValue = oldValue == null && newValue instanceof Map ? Map.of() : oldValue;
        newValue = newValue == null && oldValue instanceof Map ? Map.of() : newValue;
      }
      if (oldValue == null) {
        diff.get(ManagedSchemaDiff.ADDED_KEY_STRING).put(keyPath, newValue);
      } else if (newValue == null) {
        diff.get(ManagedSchemaDiff.REMOVED_KEY_STRING).put(keyPath, oldValue);
      } else if (oldValue instanceof Map<?, ?> oldMap && newValue instanceof Map<?, ?> newMap) {
        collect(keyPath, oldMap, newMap, diff);
      } else if (!oldValue.equals(newValue)) {
        diff.get(ManagedSchemaDiff.UPDATED_KEY_STRING).put(keyPath, List.of(oldValue, newValue));
      }
    }
  }

  /**
   * Whether the path holds independent entries: each top-level section, such as {@code userProps}
   * or a plugin type like {@code updateProcessor}, and each param set in {@code params}.
   */
  private static boolean isEntryGroup(String path) {
    int depth = path.split("/").length;
    return depth == 1 || (depth == 2 && path.startsWith(RequestParams.NAME + "/"));
  }

  @SuppressWarnings("unchecked")
  private static Map<String, Object> read(ConfigSetService service, String configSet, String file)
      throws IOException {
    byte[] data = service.downloadFileFromConfig(configSet, file);
    if (data == null || data.length == 0) {
      return Map.of();
    }
    Map<String, Object> json = Utils.getDeepCopy((Map<String, Object>) Utils.fromJSON(data), 5);
    // the designer's own settings and each param set's version aren't configuration changes
    if (json.get("userProps") instanceof Map<?, ?> userProps) {
      userProps.keySet().removeIf(key -> String.valueOf(key).startsWith(DESIGNER_KEY));
      if (userProps.isEmpty()) {
        json.remove("userProps");
      }
    }
    if (json.get(RequestParams.NAME) instanceof Map<?, ?> paramSets) {
      paramSets.values().forEach(paramSet -> ((Map<?, ?>) paramSet).remove(""));
    }
    return json;
  }
}
