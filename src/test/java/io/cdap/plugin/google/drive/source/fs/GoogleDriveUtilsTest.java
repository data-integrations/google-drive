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

import com.google.api.client.json.gson.GsonFactory;
import com.google.api.client.testing.http.MockHttpTransport;
import com.google.api.client.testing.http.MockLowLevelHttpResponse;
import com.google.api.client.util.DateTime;
import com.google.api.services.drive.Drive;
import com.google.api.services.drive.model.File;
import com.google.api.services.drive.model.FileList;
import com.google.common.collect.ImmutableMap;
import org.apache.hadoop.fs.Path;
import org.junit.Assert;
import org.junit.Test;

import java.io.IOException;
import java.net.URLDecoder;
import java.util.Collections;
import java.util.Map;

/**
 * Tests for {@link GoogleDriveUtils}.
 */
public class GoogleDriveUtilsTest {

  private static final String FILE_ID = "file-id";
  private static final Path FILE_PARENT = new Path("drive://drive.google.com/drive/file/d/" + FILE_ID);
  private static final Path DEFAULT_FILE = new Path(FILE_PARENT, "default.txt");
  private static final String FOLDERS = "drive://drive.google.com/drive/folders/";
  private static final Path FOLDER = new Path(FOLDERS + "folder-id");
  // name of a file in Google Drive, and the name in its path
  private static final Map<String, String> NAMES = ImmutableMap.<String, String>builder()
    .put("data.csv", "data.csv")
    .put("sales (2026) #1.csv", "sales (2026) #1.csv")
    .put("sales?.csv", "sales?.csv")
    .put("données.csv", "données.csv")
    .put("売上表.csv", "売上表.csv")
    .put("default.txt", "default.txt")
    .put("12/28 sales.csv", "12-28 sales.csv")
    .put("sales/../june.csv.gz", "sales-..-june.csv.gz")
    .put("10:30.csv", "10-30.csv")
    .put("foo://bar/data.csv", "foo---bar-data.csv")
    .put("a\\b.csv", "a-b.csv")
    .put("a\r\nb.csv", "a--b.csv")
    .put(".", "default.txt")
    .put("..", "default.txt")
    .put("", "default.txt")
    .build();

  private MockHttpTransport transport;

  @Test
  public void testListObjectStatusKeepsFileId() throws IOException {
    for (Map.Entry<String, String> name : NAMES.entrySet()) {
      assertFilePath(name.getValue(), getFilePath(name.getKey()));
    }
    assertFilePath("default.txt", getFilePath(null));
    Path custom = new Path(FILE_PARENT, "other.csv");
    Path normalized = GoogleDriveUtils.listObjectStatus(
      createDrive(createFile(FILE_ID, "12/28 sales.csv", "text/csv")), custom, false, FILE_ID).getPath();
    assertFilePath("12-28 sales.csv", normalized);
  }

  @Test
  public void testListStatusKeepsFileId() throws IOException {
    for (Map.Entry<String, String> name : NAMES.entrySet()) {
      assertFilePath(name.getValue(), getPathInFolder(createFile(FILE_ID, name.getKey(), "text/csv")));
    }
    assertFilePath("default.txt", getPathInFolder(createFile(FILE_ID, null, "text/csv")));
  }

  @Test
  public void testListStatusOfSubfolder() throws IOException {
    File folder = createFile("subfolder-id", "2026/12", "application/vnd.google-apps.folder");

    Assert.assertEquals(new Path(FOLDERS + "subfolder-id"), getPathInFolder(folder));
  }

  @Test
  public void testListObjectStatusReturnsCanonicalFolderPath() throws IOException {
    File folder = createFile("folder-id", "My Folder", "application/vnd.google-apps.folder");
    Path actual = GoogleDriveUtils.listObjectStatus(
      createDrive(folder), new Path("/drive/folders/folder-id"), true, "folder-id").getPath();

    Assert.assertEquals(FOLDER, actual);
  }

  @Test
  public void testListStatusAppliesFilterToFolder() throws IOException {
    FileList files = new FileList().setFiles(Collections.emptyList());

    GoogleDriveUtils.listStatus(createDrive(files), FOLDER, "name = 'a' or name = 'b'");

    String url = URLDecoder.decode(transport.getLowLevelHttpRequest().getUrl(), "UTF-8");
    Assert.assertTrue(url, url.contains("q='folder-id' in parents and "));
    Assert.assertTrue(url, url.contains(" and (name = 'a' or name = 'b')"));
  }

  @Test
  public void testListStatusRejectsInvalidFilter() throws IOException {
    FileList files = new FileList().setFiles(Collections.emptyList());
    for (String filter : new String[]{
      "name = 'a') or (trashed = false", "name = 'a\\\\') or (x = 'y'", "name = \"'\") or (name != \"'\"",
      "(name = 'a'", "name = 'unclosed", "name = \"unclosed"}) {
      try {
        Object result = GoogleDriveUtils.listStatus(createDrive(files), FOLDER, filter);
        Assert.fail("Expected an error for " + filter + ", but got " + result);
      } catch (IllegalArgumentException e) {
        Assert.assertTrue(e.getMessage(), e.getMessage().startsWith("Invalid Google Drive filter:"));
      }
      Assert.assertNull(transport.getLowLevelHttpRequest());
    }
  }

  @Test
  public void testInvalidIdentifiers() throws IOException {
    for (String id : new String[]{"a b", "a'b", "a:b", "a\\b"}) {
      assertInvalidIdentifier(() -> GoogleDriveUtils.getFileId(new Path("/drive/file/d/" + id + "/data.csv")));
      assertInvalidIdentifier(() -> GoogleDriveUtils.listStatus(createDrive(new FileList()),
                                                                new Path(FOLDERS + id), null));
      assertInvalidIdentifier(() -> GoogleDriveUtils.listObjectStatus(createDrive(new File()), FOLDER, true, id));
      assertInvalidIdentifier(() -> getPathInFolder(createFile(id, "data.csv", "text/csv")));
    }
    assertInvalidIdentifier(() -> getPathInFolder(createFile("..", "data.csv", "text/csv")));
    assertInvalidIdentifier(() -> getPathInFolder(createFile("a b", "sub", "application/vnd.google-apps.folder")));
  }

  @Test
  public void testInvalidFilePaths() {
    for (Path path : new Path[]{null, new Path("drive://drive.google.com/"), new Path("/"),
      new Path("drive://drive.google.com/drive/folders/folder-id"), new Path("/drive/file/d/data.csv")}) {
      try {
        String id = GoogleDriveUtils.getFileId(path);
        Assert.fail("Expected an error for " + path + ", but got " + id);
      } catch (IllegalArgumentException e) {
        Assert.assertTrue(e.getMessage(), e.getMessage().startsWith("Invalid Google Drive file path "));
      }
    }
  }

  @Test
  public void testFolderIdValidation() {
    Assert.assertEquals("folder-id", GoogleDriveUtils.getFolderId(FOLDER));
    Assert.assertEquals("folder-id", GoogleDriveUtils.getFolderId(new Path(FOLDERS + "folder-id/")));
    Assert.assertEquals("folder-id", GoogleDriveUtils.getFolderId(new Path("/drive/folders/folder-id")));
    for (Path path : new Path[]{null, new Path("drive://drive.google.com/"), new Path("/"),
      new Path(FOLDERS), new Path("/drive/folders/a/b"), FILE_PARENT, DEFAULT_FILE}) {
      try {
        String id = GoogleDriveUtils.getFolderId(path);
        Assert.fail("Expected an error for " + path + ", but got " + id);
      } catch (IllegalArgumentException e) {
        Assert.assertTrue(e.getMessage(), e.getMessage().startsWith("Invalid Google Drive folder path "));
      }
    }
  }

  private interface Call {
    Object run() throws IOException;
  }

  private static void assertInvalidIdentifier(Call call) throws IOException {
    try {
      Object result = call.run();
      Assert.fail("Expected an error, but got " + result);
    } catch (IllegalArgumentException e) {
      Assert.assertTrue(e.getMessage(), e.getMessage().startsWith("Invalid Google Drive identifier '"));
    }
  }

  private static void assertFilePath(String name, Path path) {
    Assert.assertEquals(FILE_PARENT, path.getParent());
    Assert.assertEquals(name, path.getName());
    Assert.assertEquals(FILE_ID, GoogleDriveUtils.getFileId(path));
    // paths are passed on as text
    Assert.assertEquals(path, new Path(path.toString()));
  }

  private Path getFilePath(String name) throws IOException {
    return GoogleDriveUtils.listObjectStatus(createDrive(createFile(FILE_ID, name, "text/csv")), DEFAULT_FILE, false,
                                             FILE_ID).getPath();
  }

  private Path getPathInFolder(File file) throws IOException {
    FileList files = new FileList().setFiles(Collections.singletonList(file));
    return GoogleDriveUtils.listStatus(createDrive(files), FOLDER, null)[0].getPath();
  }

  private static File createFile(String id, String name, String mimeType) {
    return new File().setId(id).setName(name).setMimeType(mimeType).setSize(1L).setModifiedTime(new DateTime(0));
  }

  /**
   * Creates a client that answers every request with the given object.
   */
  private Drive createDrive(Object response) throws IOException {
    GsonFactory jsonFactory = GsonFactory.getDefaultInstance();
    transport = new MockHttpTransport.Builder()
      .setLowLevelHttpResponse(new MockLowLevelHttpResponse()
                                 .setContentType("application/json")
                                 .setContent(jsonFactory.toByteArray(response)))
      .build();
    return new Drive.Builder(transport, jsonFactory, null).setApplicationName("test").build();
  }
}
