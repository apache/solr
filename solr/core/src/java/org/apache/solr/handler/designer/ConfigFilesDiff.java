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

  static final List<String> FILES = List.of(CONFIGOVERLAY_JSON, RequestParams.RESOURCE);

  private static final String USER_PROPS = "userProps";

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
    Map<String, Object> added = new TreeMap<>();
    Map<String, Object> removed = new TreeMap<>();
    Map<String, Object> updated = new TreeMap<>();
    collect("", before, after, added, removed, updated);
    Map<String, Object> diff = new LinkedHashMap<>();
    if (!added.isEmpty()) {
      diff.put(ManagedSchemaDiff.ADDED_KEY_STRING, added);
    }
    if (!removed.isEmpty()) {
      diff.put(ManagedSchemaDiff.REMOVED_KEY_STRING, removed);
    }
    if (!updated.isEmpty()) {
      diff.put(ManagedSchemaDiff.UPDATED_KEY_STRING, updated);
    }
    return diff;
  }

  private static void collect(
      String path,
      Map<?, ?> before,
      Map<?, ?> after,
      Map<String, Object> added,
      Map<String, Object> removed,
      Map<String, Object> updated) {
    Set<Object> keys = new LinkedHashSet<>(before.keySet());
    keys.addAll(after.keySet());
    for (Object key : keys) {
      String keyPath = path.isEmpty() ? String.valueOf(key) : path + "/" + key;
      Object oldValue = before.get(key);
      Object newValue = after.get(key);
      // report each entry of a group, such as updateProcessor or userProps, on its own
      if (oldValue == null && isGroup(keyPath, newValue)) {
        collect(keyPath, Map.of(), (Map<?, ?>) newValue, added, removed, updated);
      } else if (newValue == null && isGroup(keyPath, oldValue)) {
        collect(keyPath, (Map<?, ?>) oldValue, Map.of(), added, removed, updated);
      } else if (oldValue == null) {
        added.put(keyPath, newValue);
      } else if (newValue == null) {
        removed.put(keyPath, oldValue);
      } else if (oldValue instanceof Map<?, ?> oldMap && newValue instanceof Map<?, ?> newMap) {
        collect(keyPath, oldMap, newMap, added, removed, updated);
      } else if (!oldValue.equals(newValue)) {
        updated.put(keyPath, List.of(oldValue, newValue));
      }
    }
  }

  /** Whether value groups independent entries: named plugins, or user properties. */
  private static boolean isGroup(String path, Object value) {
    return value instanceof Map<?, ?> map
        && !map.isEmpty()
        && (USER_PROPS.equals(path) || map.values().stream().allMatch(v -> v instanceof Map));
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
    if (json.get(USER_PROPS) instanceof Map<?, ?> userProps) {
      userProps.keySet().removeIf(key -> String.valueOf(key).startsWith(DESIGNER_KEY));
      if (userProps.isEmpty()) {
        json.remove(USER_PROPS);
      }
    }
    if (json.get(RequestParams.NAME) instanceof Map<?, ?> paramSets) {
      paramSets.values().forEach(paramSet -> ((Map<?, ?>) paramSet).remove(""));
    }
    return json;
  }
}
