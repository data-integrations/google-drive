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

package io.cdap.plugin.google.common;

import com.google.api.client.json.gson.GsonFactory;
import com.google.api.client.testing.http.MockHttpTransport;
import com.google.api.client.testing.http.MockLowLevelHttpResponse;
import com.google.api.services.drive.Drive;
import io.cdap.plugin.google.drive.source.GoogleDriveSourceConfig;
import org.junit.Assert;
import org.junit.Test;

import java.io.IOException;
import java.net.URLDecoder;
import java.util.Collections;
import java.util.concurrent.ExecutionException;

/**
 * Tests for {@link GoogleDriveFilteringClient}.
 */
public class GoogleDriveFilteringClientTest {

  @Test
  public void testFilterIsGroupedInQuery() throws Exception {
    for (String filter : new String[]{
      "name = 'a' or name = 'b'",
      "name = 'it\\'s (ok)'",
      "name = 'dir\\\\' and trashed = false",
      "name = \"O'Brien\"",
      "name = \"say \\\"hi)\\\"\"",
      "name = \"dir\\\\\" and trashed = false",
      "fullText contains '\"phrase\"'",
      "((name = 'a') or (name = 'b'))"}) {
      MockHttpTransport transport = createTransport();
      GoogleDriveSourceConfig config = createConfig(IdentifierType.DIRECTORY_IDENTIFIER, "folder-id");
      config.setFilter(filter);

      createClient(config, transport).getFilesSummary(Collections.emptyList());

      String url = URLDecoder.decode(transport.getLowLevelHttpRequest().getUrl(), "UTF-8");
      Assert.assertTrue(url, url.contains("q='folder-id' in parents and "));
      Assert.assertTrue(url, url.contains(" and (" + filter + ")"));
    }
  }

  @Test
  public void testInvalidFiltersAreRejected() throws Exception {
    for (String filter : new String[]{
      "name = 'a') or (trashed = false",
      "name = 'a\\\\') or (trashed = false",
      "name = \"'\") or (name != \"'\"",
      "name = \"a\\\\\") or (trashed = false",
      "(name = 'a'",
      ")(",
      "name = 'unclosed",
      "name = 'trailing\\",
      "name = \"unclosed",
      "name = \"trailing\\"}) {
      MockHttpTransport transport = createTransport();
      GoogleDriveSourceConfig config = createConfig(IdentifierType.DIRECTORY_IDENTIFIER, "folder-id");
      config.setFilter(filter);
      try {
        Object result = createClient(config, transport).getFilesSummary(Collections.emptyList());
        Assert.fail("Expected an error for " + filter + ", but got " + result);
      } catch (ExecutionException e) {
        Assert.assertTrue(String.valueOf(e.getCause()), e.getCause() instanceof IllegalArgumentException);
        Assert.assertTrue(e.getCause().getMessage(),
                          e.getCause().getMessage().startsWith("Invalid Google Drive filter:"));
      }
      Assert.assertNull(transport.getLowLevelHttpRequest());
    }
  }

  @Test
  public void testInvalidIdentifiersAreRejected() throws Exception {
    for (IdentifierType type : IdentifierType.values()) {
      GoogleDriveSourceConfig config = createConfig(type, "a' or 'b");
      MockHttpTransport transport = createTransport();
      try {
        Object result = createClient(config, transport).getFilesSummary(Collections.emptyList());
        Assert.fail("Expected an error, but got " + result);
      } catch (ExecutionException e) {
        Assert.assertTrue(String.valueOf(e.getCause()), e.getCause() instanceof IllegalArgumentException);
        Assert.assertTrue(e.getCause().getMessage(),
                          e.getCause().getMessage().startsWith("Invalid Google Drive identifier '"));
      }
      Assert.assertNull(transport.getLowLevelHttpRequest());
    }
  }

  private static MockHttpTransport createTransport() {
    return new MockHttpTransport.Builder()
      .setLowLevelHttpResponse(new MockLowLevelHttpResponse()
                                 .setContentType("application/json")
                                 .setContent("{\"files\": []}"))
      .build();
  }

  private static GoogleDriveSourceConfig createConfig(IdentifierType type, String identifier) {
    GoogleDriveSourceConfig config = new GoogleDriveSourceConfig(null);
    config.setAuthType("oAuth2");
    config.setoAuthMethod(OAuthMethod.ACCESS_TOKEN.name());
    config.setAccessToken("token");
    config.setModificationDateRange("lifetime");
    config.setIdentifierType(type.name());
    if (type == IdentifierType.FILE_IDENTIFIER) {
      config.setFileIdentifier(identifier);
    } else {
      config.setDirectoryIdentifier(identifier);
    }
    return config;
  }

  private static GoogleDriveFilteringClient<GoogleDriveSourceConfig> createClient(
    GoogleDriveSourceConfig config, MockHttpTransport transport) throws IOException {
    Drive drive = new Drive.Builder(transport, GsonFactory.getDefaultInstance(), null)
      .setApplicationName("test")
      .build();
    return new GoogleDriveFilteringClient<GoogleDriveSourceConfig>(config) {
      @Override
      public Drive getDriveClient() {
        return drive;
      }
    };
  }
}
