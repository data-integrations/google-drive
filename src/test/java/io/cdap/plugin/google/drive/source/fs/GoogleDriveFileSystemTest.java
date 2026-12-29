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

package io.cdap.plugin.google.drive.source.fs;

import io.cdap.plugin.google.drive.source.GoogleDriveInputFormatProvider;
import io.cdap.plugin.google.drive.source.GoogleDriveSourceConfig;
import io.cdap.plugin.google.sheets.source.GoogleSheetsInputFormatProvider;
import io.cdap.plugin.google.sheets.source.GoogleSheetsSourceConfig;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.junit.Assert;
import org.junit.Test;

import java.io.IOException;
import java.net.URI;

/**
 * Tests for {@link GoogleDriveFileSystem}.
 */
public class GoogleDriveFileSystemTest {

  @Test
  public void testUri() throws IOException {
    GoogleDriveFileSystem fileSystem = createFileSystem("drive://drive.google.com/drive/folders/folder-id");

    Assert.assertEquals(URI.create("drive://drive.google.com"), fileSystem.getUri());
    Assert.assertEquals("drive", fileSystem.getScheme());
  }

  @Test
  public void testOtherUrisAreRejected() {
    for (String uri : new String[]{"drive://example.com/drive/folders/folder-id", "drive:/drive/folders/folder-id",
      "foo://drive.google.com/drive/folders/folder-id"}) {
      try {
        URI actual = createFileSystem(uri).getUri();
        Assert.fail("Expected an error, but got " + actual);
      } catch (IOException e) {
        Assert.assertTrue(e.getMessage(), e.getMessage().startsWith("Invalid Google Drive URI"));
      }
    }
  }

  @Test
  public void testPathsOfOtherFileSystemsAreRejected() throws IOException {
    GoogleDriveFileSystem fileSystem = createFileSystem("drive://drive.google.com/drive/folders/folder-id");
    Path path = new Path("drive://example.com/drive/file/d/file-id/data.csv");

    for (int i = 0; i < 3; i++) {
      try {
        Object result = i == 0 ? fileSystem.open(path)
          : i == 1 ? fileSystem.getFileStatus(path) : fileSystem.listStatus(path);
        Assert.fail("Expected an error, but got " + result);
      } catch (IllegalArgumentException e) {
        Assert.assertTrue(e.getMessage(), e.getMessage().startsWith("Wrong FS"));
      }
    }
  }

  @Test
  public void testUnqualifiedFolderPathUsesFolderBranch() throws IOException {
    GoogleDriveFileSystem fileSystem = createFileSystem("drive://drive.google.com/drive/folders/folder-id");
    try {
      Object result = fileSystem.listStatus(new Path("/drive/folders/bad id"));
      Assert.fail("Expected an error, but got " + result);
    } catch (IllegalArgumentException e) {
      Assert.assertTrue(e.getMessage(), e.getMessage().startsWith("Invalid Google Drive identifier 'bad id'"));
    }
    Path nested = new Path("/drive/folders/a/b");
    for (int i = 0; i < 2; i++) {
      try {
        Object result = i == 0 ? fileSystem.listStatus(nested) : fileSystem.getFileStatus(nested);
        Assert.fail("Expected an error, but got " + result);
      } catch (IllegalArgumentException e) {
        Assert.assertTrue(e.getMessage(), e.getMessage().startsWith("Invalid Google Drive folder path "));
      }
    }
  }

  @Test
  public void testSerializedConfigDoesNotExpandVariables() throws IOException {
    Configuration conf = new Configuration(false);
    conf.set("secret.token", "expanded");
    String json = "{\"properties\": {\"referenceName\": \"test\", \"authType\": \"oAuth2\", " +
      "\"oAuthMethod\": \"ACCESS_TOKEN\", \"accessToken\": \"tok${secret.token}\"}}";
    conf.set(GoogleDriveInputFormatProvider.PROPERTY_CONFIG_JSON, json);

    GoogleDriveSourceConfig driveConfig = GoogleDriveInputFormatProvider.extractPropertiesFromConfig(conf);
    Assert.assertEquals("tok${secret.token}", driveConfig.getAccessToken());

    GoogleSheetsSourceConfig sheetsConfig = GoogleSheetsInputFormatProvider.extractPropertiesFromConfig(conf);
    Assert.assertEquals("tok${secret.token}", sheetsConfig.getAccessToken());
  }

  private static GoogleDriveFileSystem createFileSystem(String uri) throws IOException {
    Configuration conf = new Configuration(false);
    conf.set(GoogleDriveInputFormatProvider.PROPERTY_CONFIG_JSON,
             "{\"properties\": {\"referenceName\": \"test\", \"authType\": \"oAuth2\", " +
               "\"oAuthMethod\": \"ACCESS_TOKEN\", \"accessToken\": \"token\"}}");
    GoogleDriveFileSystem fileSystem = new GoogleDriveFileSystem();
    fileSystem.initialize(URI.create(uri), conf);
    return fileSystem;
  }
}
