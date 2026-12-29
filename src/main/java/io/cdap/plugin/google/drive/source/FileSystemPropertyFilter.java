/*
 * Copyright © 2026 Cask Data, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not
 * use this file except in compliance with the License. You may obtain a copy of
 * the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations under
 * the License.
 */

package io.cdap.plugin.google.drive.source;

import com.google.common.collect.ImmutableSet;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nullable;

/**
 * Keeps only explicitly supported file system properties whose values do not contain variable substitution markers.
 */
final class FileSystemPropertyFilter {

  private static final Logger LOG = LoggerFactory.getLogger(FileSystemPropertyFilter.class);

  private static final Set<String> ALLOWED = ImmutableSet.of(
    "mapreduce.input.fileinputformat.input.dir.recursive",
    "mapreduce.input.fileinputformat.input.dir.nonrecursive.ignore.subdirs",
    "mapreduce.input.fileinputformat.list-status.num-threads",
    "mapreduce.input.fileinputformat.split.maxsize",
    "mapreduce.input.fileinputformat.split.minsize",
    "mapreduce.input.linerecordreader.line.maxlength",
    "mapred.input.dir.recursive",
    "mapred.max.split.size",
    "mapred.min.split.size",
    "mapred.linerecordreader.maxlength",
    "textinputformat.record.delimiter");

  private FileSystemPropertyFilter() {
  }

  /**
   * Returns only allowed properties whose values do not contain {@code "${"}, skipping null or blank keys and null
   * values.
   */
  static Map<String, String> filter(@Nullable Map<String, String> properties) {
    if (properties == null) {
      return Collections.emptyMap();
    }
    Map<String, String> allowed = new HashMap<>();
    Set<String> ignored = new HashSet<>();
    for (Map.Entry<String, String> property : properties.entrySet()) {
      String rawKey = property.getKey();
      String value = property.getValue();
      if (rawKey == null || value == null) {
        continue;
      }
      // Hadoop trims the names as well
      String name = rawKey.trim();
      if (name.isEmpty()) {
        continue;
      }
      if (ALLOWED.contains(name) && !value.contains("${")) {
        allowed.put(name, value);
      } else {
        ignored.add(name);
      }
    }
    if (!ignored.isEmpty()) {
      LOG.warn("Ignoring unsupported file system properties: {}", ignored);
    }
    return allowed;
  }
}
