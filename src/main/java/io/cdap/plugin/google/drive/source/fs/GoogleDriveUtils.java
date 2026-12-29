/*
 * Copyright © 2025 Cask Data, Inc.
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

import com.google.api.services.drive.Drive;
import com.google.api.services.drive.model.File;
import com.google.api.services.drive.model.FileList;
import com.google.common.base.Strings;
import io.cdap.plugin.google.common.GoogleAuthBaseConfig;
import io.cdap.plugin.google.common.GoogleFilteringSourceConfig;
import io.cdap.plugin.google.drive.source.GoogleDriveSourceConfig;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.permission.FsPermission;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import javax.annotation.Nullable;

/**
 * Utility class for Google Drive operations.
 */
public class GoogleDriveUtils {
  /**
   * A set of MIME types representing Google-native files in Google Drive that are not
   * directly downloadable (e.g., Google Docs, Sheets, Slides, etc.).
   *
   * This set is used to filter out these types when listing files, ensuring only
   * downloadable files such as CSV, JSON, etc., are returned.
   *
   * Common Google-native MIME types:
   * <ul>
   *   <li>Google Docs: {@code application/vnd.google-apps.document}</li>
   *   <li>Google Sheets: {@code application/vnd.google-apps.spreadsheet}</li>
   *   <li>Google Slides: {@code application/vnd.google-apps.presentation}</li>
   *   <li>Google Forms: {@code application/vnd.google-apps.form}</li>
   *   <li>Google Drawings: {@code application/vnd.google-apps.drawing}</li>
   *   <li>Google Apps Scripts: {@code application/vnd.google-apps.script}</li>
   *   <li>Google Maps: {@code application/vnd.google-apps.map}</li>
   * </ul>
   *
   * @see <a href="https://developers.google.com/drive/api/v3/mime-types">Google Drive MIME types</a>
   */
  private static final Set<String> GOOGLE_NATIVE_MIME_TYPES = new HashSet<>(Arrays.asList(
    "application/vnd.google-apps.document",
    "application/vnd.google-apps.spreadsheet",
    "application/vnd.google-apps.presentation",
    "application/vnd.google-apps.form",
    "application/vnd.google-apps.drawing",
    "application/vnd.google-apps.script",
    "application/vnd.google-apps.map"
  ));
  private static final String FIELDS_TO_RETURN = "id, name, mimeType, size, modifiedTime";
  private static final String GOOGLE_DRIVE_FOLDER_MIME_TYPE = "application/vnd.google-apps.folder";
  // characters that are not supported in the name of a path
  private static final Pattern UNSUPPORTED_CHARACTERS = Pattern.compile("[/\\\\:\\p{Cntrl}]");

  /**
   * Retrieves the file ID for a given file or directory in Google Drive using its name.
   *
   * @param filePath The {@link Path} whose corresponding Google Drive file ID is to be retrieved.
   * @return The file ID as a {@link String}.
   */
  public static String getFileId(Path filePath) {
    // path shape is /drive/file/d/<fileId>/<fileName>
    Path parent = filePath == null ? null : filePath.getParent();
    Path prefix = parent == null ? null : parent.getParent();
    if (prefix == null
      || !GoogleDriveSourceConfig.GOOGLE_DRIVE_FILE_PATH_PREFIX.equals(prefix.toUri().getPath())) {
      throw new IllegalArgumentException(String.format("Invalid Google Drive file path '%s'.", filePath));
    }
    return GoogleAuthBaseConfig.checkIdentifier(parent.getName());
  }

  /**
   * Retrieves the folder ID from a Google Drive folder path.
   *
   * @param folderPath The {@link Path} whose corresponding Google Drive folder ID is to be retrieved.
   * @return The folder ID as a {@link String}.
   */
  public static String getFolderId(Path folderPath) {
    // path shape is /drive/folders/<folderId>
    Path parent = folderPath == null ? null : folderPath.getParent();
    if (parent == null
      || !GoogleDriveSourceConfig.GOOGLE_DRIVE_FOLDER_PATH_PREFIX.equals(parent.toUri().getPath())) {
      throw new IllegalArgumentException(String.format("Invalid Google Drive folder path '%s'.", folderPath));
    }
    return GoogleAuthBaseConfig.checkIdentifier(folderPath.getName());
  }

  /**
   * Lists the files and directories under a specified Google Drive directory and returns
   * an array of {@link FileStatus} objects representing their metadata.
   *
   * For files, the actual size is returned. For directories, the size is set to 0.
   * All entries are marked with default permission, and placeholder owner and group values.
   *
   * @param driveService The authenticated {@link Drive} service instance used to interact with the Drive API.
   * @param dirPath      The Hadoop {@link Path} representing the target directory in Google Drive.
   * @return An array of {@link FileStatus} objects for all files and subdirectories found in the given directory.
   * @throws IOException If the directory is not found or the Drive API request fails.
   */
  public static FileStatus[] listStatus(Drive driveService, Path dirPath, String filter) throws IOException {
    List<FileStatus> fileStatuses = new ArrayList<>();

    String dirId = getFolderId(dirPath);

    // Query Google Drive for files in the directory
    StringBuilder query = new StringBuilder("'" + dirId + "' in parents and trashed = false");
    query.append(" and ").append(getGoogleNativeExclusionQuery());
    if (!Strings.isNullOrEmpty(filter)) {
      query.append(" and (").append(GoogleFilteringSourceConfig.checkFilter(filter)).append(")");
    }

    FileList result = driveService.files().list()
      .setQ(query.toString())
      .setFields("files(id, name, mimeType, size, modifiedTime)")
      .setSupportsAllDrives(true)
      .setSupportsTeamDrives(true)
      .setIncludeItemsFromAllDrives(true)
      .execute();

    for (File file : result.getFiles()) {
      boolean isDirectory = GOOGLE_DRIVE_FOLDER_MIME_TYPE.equals(file.getMimeType());

      Path filePathWithFilePrefix = isDirectory
        ? getPath(GoogleDriveSourceConfig.GOOGLE_DRIVE_FOLDER_PATH_PREFIX,
                  GoogleAuthBaseConfig.checkIdentifier(file.getId()))
        : getFilePath(file.getId(), file.getName());
      FileStatus fileStatus = new FileStatus(
        isDirectory ? 0 : file.getSize(),
        isDirectory,
        1,
        file.getSize() == null ? 0 : file.getSize(),
        file.getModifiedTime().getValue(),
        0,
        FsPermission.getDefault(),
        "owner",
        "group",
        filePathWithFilePrefix
      );

      fileStatuses.add(fileStatus);
    }

    return fileStatuses.toArray(new FileStatus[0]);
  }

  /**
   * Retrieves the status of a specific file or directory in Google Drive.
   * @param driveService The authenticated {@link Drive} service instance used to interact with the Drive API.
   * @param path The Hadoop {@link Path} representing the target file or directory.
   * @param isDir Indicates whether the path is a directory.
   * @param objectId The Google Drive file ID corresponding to the path.
   */
  public static FileStatus listObjectStatus(Drive driveService, Path path, boolean isDir, String objectId)
      throws IOException {
    File fileSummary = driveService.files()
        .get(GoogleAuthBaseConfig.checkIdentifier(objectId))
        .setFields(FIELDS_TO_RETURN)
        .setSupportsAllDrives(true)
        .execute();

    Path pathWithFileName = isDir
      ? getPath(GoogleDriveSourceConfig.GOOGLE_DRIVE_FOLDER_PATH_PREFIX, objectId)
      : getFilePath(objectId, fileSummary.getName());
    return new FileStatus(
        fileSummary.getSize() == null ? 0 : fileSummary.getSize(),
        isDir,
        1,
        fileSummary.getSize() == null ? 0 : fileSummary.getSize(),
        fileSummary.getModifiedTime().getValue(),
        0,
        FsPermission.getDefault(),
        "owner",
        "group",
        pathWithFileName
    );
  }

  /**
   * Returns the path of a file, which has the file ID as the parent and the file name as the last component.
   * Only the ID is used to read the file. The name shows which file it is, and has the file extension.
   *
   * @param fileId   The Google Drive file ID.
   * @param fileName The name of the file in Google Drive. Characters that are not supported in a path are replaced.
   * @return The {@link Path} of the file.
   */
  private static Path getFilePath(String fileId, @Nullable String fileName) {
    String name = UNSUPPORTED_CHARACTERS.matcher(Strings.nullToEmpty(fileName)).replaceAll("-");
    if (name.isEmpty() || ".".equals(name) || "..".equals(name)) {
      name = GoogleDriveSourceConfig.GOOGLE_DRIVE_DEFAULT_FILENAME;
    }
    return getPath(GoogleDriveSourceConfig.GOOGLE_DRIVE_FILE_PATH_PREFIX + Path.SEPARATOR
                     + GoogleAuthBaseConfig.checkIdentifier(fileId), name);
  }

  private static Path getPath(String parent, String name) {
    Path path = new Path(GoogleDriveSourceConfig.GOOGLE_DRIVE_SCHEMA, GoogleDriveSourceConfig.GOOGLE_DRIVE_AUTHORITY,
                         parent + Path.SEPARATOR + name);
    // the path has to be the given name in the given parent
    if (!GoogleDriveSourceConfig.GOOGLE_DRIVE_SCHEMA.equals(path.toUri().getScheme())
      || !GoogleDriveSourceConfig.GOOGLE_DRIVE_AUTHORITY.equals(path.toUri().getAuthority())
      || !parent.equals(path.getParent().toUri().getPath())
      || !name.equals(path.getName())) {
      throw new IllegalArgumentException(String.format("Invalid name '%s' of a file or folder in Google Drive.", name));
    }
    return path;
  }

  /**
   * Builds a Google Drive API query string that excludes all Google-native file types
   * defined in {@link #GOOGLE_NATIVE_MIME_TYPES}.
   *
   * The generated string will be used in the Drive `files().list().setQ(...)` query to
   * filter out files such as Google Docs, Sheets, Slides, etc., which are not
   * directly downloadable.
   *
   * Example output:
   * <pre>
   *   mimeType != 'application/vnd.google-apps.document' and
   *   mimeType != 'application/vnd.google-apps.spreadsheet' and
   *   ...
   * </pre>
   *
   * @return A query string that excludes all Google-native MIME types using "and" conditions.
   */
  private static String getGoogleNativeExclusionQuery() {
    return GOOGLE_NATIVE_MIME_TYPES.stream()
      .map(mime -> "mimeType != '" + mime + "'")
      .collect(Collectors.joining(" and "));
  }
}
