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

import io.cdap.cdap.etl.api.validation.ValidationFailure;
import io.cdap.cdap.etl.validation.DefaultFailureCollector;
import io.cdap.plugin.google.common.GoogleAuthBaseConfig;
import io.cdap.plugin.google.common.IdentifierType;
import io.cdap.plugin.google.common.OAuthMethod;
import io.cdap.plugin.google.drive.source.fs.GoogleDriveFileSystem;
import org.junit.Assert;
import org.junit.Test;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Tests for {@link GoogleDriveSourceConfig}.
 */
public class GoogleDriveSourceConfigTest {

  private static final String[] INVALID_IDENTIFIERS = {
    ".", "..", "a/b", "../a", "a b", "a'b", "a\\b", "foo:bar", "https://drive.google.com/drive/folders/a", "a\n"};

  @Test
  public void testPath() {
    Assert.assertEquals("drive://drive.google.com/drive/file/d/1a-B_2/default.txt",
                        createConfig(IdentifierType.FILE_IDENTIFIER, "1a-B_2").getPath());
    Assert.assertEquals("drive://drive.google.com/drive/folders/root/",
                        createConfig(IdentifierType.DIRECTORY_IDENTIFIER, "root").getPath());
  }

  @Test
  public void testPathWithInvalidIdentifier() {
    for (IdentifierType type : IdentifierType.values()) {
      for (String identifier : INVALID_IDENTIFIERS) {
        try {
          String path = createConfig(type, identifier).getPath();
          Assert.fail("Expected an error, but got " + path);
        } catch (IllegalArgumentException e) {
          Assert.assertTrue(e.getMessage(), e.getMessage().startsWith("Invalid Google Drive identifier '"));
        }
      }
    }
  }

  @Test
  public void testValidationReportsInvalidIdentifier() {
    for (IdentifierType type : IdentifierType.values()) {
      for (String identifier : INVALID_IDENTIFIERS) {
        DefaultFailureCollector collector = new DefaultFailureCollector("stage", Collections.emptyMap());

        createConfig(type, identifier).getValidationResult(collector);

        // the identifier is not used for a request, which would add another failure
        List<ValidationFailure> failures = collector.getValidationFailures();
        Assert.assertEquals(failures.toString(), 1, failures.size());
        Assert.assertTrue(failures.get(0).getMessage(), failures.get(0).getMessage().endsWith("' is not valid."));
        Assert.assertEquals(type == IdentifierType.FILE_IDENTIFIER ? GoogleAuthBaseConfig.FILE_IDENTIFIER
                              : GoogleAuthBaseConfig.DIRECTORY_IDENTIFIER,
                            failures.get(0).getCauses().get(0).getAttribute("stageConfig"));
      }
    }
  }

  @Test
  public void testUnsupportedFileSystemPropertiesAreIgnored() {
    for (String name : new String[]{
      "fs.drive.impl", " fs.drive.impl ", "FS.DRIVE.IMPL", "fs.drive.impl.disable.cache", "fs.defaultFS",
      "cdap.google.config", "cdap.other", "dfs.replication", "hadoop.tmp.dir",
      "mapreduce.input.fileinputformat.inputdir", "mapreduce.input.fileinputformat.split.maxsize.extra",
      "mapred.input.dir", "MAPRED.MAX.SPLIT.SIZE", "mapreduce.input.pathFilter.class",
      "yarn.log.dir", "spark.app.name", "ssl.server.name", "io.compression.codecs", "io.serializations",
      "google.cloud.name", "path.tracking.path.field", "path.filter.regex", "schema", "parquet.compression",
      "avro.schema.literal", "custom.unknown"}) {
      GoogleDriveSourceConfig config = createConfig(IdentifierType.FILE_IDENTIFIER, "id");
      Map<String, String> expected = config.getFileSystemProperties(null);
      config.setFileSystemProperties(String.format("{\"%s\": \"value\"}", name));

      Assert.assertEquals(name, expected, config.getFileSystemProperties(null));
      Assert.assertEquals(GoogleDriveFileSystem.class.getName(), expected.get("fs.drive.impl"));
      Assert.assertEquals("true", expected.get("fs.drive.impl.disable.cache"));
      Assert.assertTrue(expected.containsKey("cdap.google.config"));
    }
  }

  @Test
  public void testAllowedFileSystemPropertiesAreUsed() {
    for (String name : new String[]{
      "textinputformat.record.delimiter",
      "mapreduce.input.fileinputformat.input.dir.recursive",
      "mapreduce.input.fileinputformat.input.dir.nonrecursive.ignore.subdirs",
      "mapreduce.input.fileinputformat.list-status.num-threads",
      "mapreduce.input.fileinputformat.split.maxsize",
      "mapreduce.input.fileinputformat.split.minsize",
      "mapreduce.input.linerecordreader.line.maxlength",
      "mapred.input.dir.recursive",
      "mapred.max.split.size",
      "mapred.min.split.size",
      "mapred.linerecordreader.maxlength"}) {
      GoogleDriveSourceConfig config = createConfig(IdentifierType.FILE_IDENTIFIER, "id");
      config.setFileSystemProperties(String.format("{\" %s \": \"$value\"}", name));

      Assert.assertEquals(name, "$value", config.getFileSystemProperties(null).get(name));
    }
  }

  @Test
  public void testVariableSubstitutionValuesAreIgnored() {
    GoogleDriveSourceConfig config = createConfig(IdentifierType.FILE_IDENTIFIER, "id");
    Map<String, String> expected = config.getFileSystemProperties(null);
    config.setFileSystemProperties(
      "{\"textinputformat.record.delimiter\": \"${user.name}\", \"mapred.max.split.size\": \"1${x}2\"}");

    Assert.assertEquals(expected, config.getFileSystemProperties(null));
  }

  @Test
  public void testEmptyAndNullFileSystemPropertiesAreIgnored() {
    GoogleDriveSourceConfig baseline = createConfig(IdentifierType.FILE_IDENTIFIER, "id");
    Map<String, String> expected = baseline.getFileSystemProperties(null);
    for (String json : new String[]{"", "   ", "null", "{\"\": \"v\", \"   \": \"v\", \"k\": null}"}) {
      GoogleDriveSourceConfig config = createConfig(IdentifierType.FILE_IDENTIFIER, "id");
      config.setFileSystemProperties(json);
      Assert.assertEquals(json, expected, config.getFileSystemProperties(null));
    }
    Assert.assertEquals(Collections.emptyMap(), FileSystemPropertyFilter.filter(null));
    Map<String, String> withNullKey = new HashMap<>();
    withNullKey.put(null, "v");
    Assert.assertEquals(Collections.emptyMap(), FileSystemPropertyFilter.filter(withNullKey));
  }

  @Test
  public void testIdentifierMacroAndValidDirectoryValidation() {
    for (IdentifierType type : IdentifierType.values()) {
      String macroField = type == IdentifierType.FILE_IDENTIFIER ? GoogleAuthBaseConfig.FILE_IDENTIFIER
        : GoogleAuthBaseConfig.DIRECTORY_IDENTIFIER;
      GoogleDriveSourceConfig config = new GoogleDriveSourceConfig(null) {
        @Override
        public boolean containsMacro(String fieldName) {
          return macroField.equals(fieldName);
        }
      };
      config.setReferenceName("test");
      config.setAuthType("oAuth2");
      config.setoAuthMethod(OAuthMethod.ACCESS_TOKEN.name());
      config.setAccessToken("token");
      config.setModificationDateRange("lifetime");
      config.getBodyFormat("string");
      config.setIdentifierType(type.name());
      DefaultFailureCollector collector = new DefaultFailureCollector("stage", Collections.emptyMap());

      config.getValidationResult(collector);
      Assert.assertEquals(Collections.emptyList(), collector.getValidationFailures());
    }

    GoogleDriveSourceConfig dirConfig = createConfig(IdentifierType.DIRECTORY_IDENTIFIER, "1a-B_2");
    dirConfig.setAccessToken(null);
    DefaultFailureCollector collector = new DefaultFailureCollector("stage", Collections.emptyMap());
    dirConfig.getValidationResult(collector);
    List<ValidationFailure> failures = collector.getValidationFailures();
    Assert.assertEquals(failures.toString(), 1, failures.size());
    Assert.assertEquals(GoogleAuthBaseConfig.ACCESS_TOKEN,
                        failures.get(0).getCauses().get(0).getAttribute("stageConfig"));
  }

  private static GoogleDriveSourceConfig createConfig(IdentifierType type, String identifier) {
    GoogleDriveSourceConfig config = new GoogleDriveSourceConfig(null);
    config.setReferenceName("test");
    config.setAuthType("oAuth2");
    config.setoAuthMethod(OAuthMethod.ACCESS_TOKEN.name());
    config.setAccessToken("token");
    config.setModificationDateRange("lifetime");
    config.getBodyFormat("string");
    config.setIdentifierType(type.name());
    if (type == IdentifierType.FILE_IDENTIFIER) {
      config.setFileIdentifier(identifier);
    } else {
      config.setDirectoryIdentifier(identifier);
    }
    return config;
  }
}
