// Copyright 2023-2026 The Buildfarm Authors. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//    https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package build.buildfarm.common.net;

import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.URLConnection;

// solely exists so that we can mock this
public class URL {
  private final java.net.URL url;

  public URL(java.net.URL url) {
    this.url = url;
  }

  public String getProtocol() {
    return url.getProtocol();
  }

  /** The explicit port, or -1 if the URL does not specify one. */
  public int getPort() {
    return url.getPort();
  }

  public String getHost() {
    return url.getHost();
  }

  public URLConnection openConnection() throws IOException {
    return url.openConnection();
  }

  /**
   * Renders this URL for logging: scheme, host, port and path only. User info, query and fragment
   * are dropped since they may carry credentials or signed tokens.
   */
  @Override
  public String toString() {
    return redact(url.toString());
  }

  /** Redacts a URI string for logging, see {@link #toString()}. */
  public static String redact(String uri) {
    try {
      URI parsed = new URI(uri);
      if (parsed.getHost() == null) {
        return "<unparseable uri>";
      }
      StringBuilder out = new StringBuilder();
      if (parsed.getScheme() != null) {
        out.append(parsed.getScheme()).append("://");
      }
      out.append(parsed.getHost());
      if (parsed.getPort() != -1) {
        out.append(':').append(parsed.getPort());
      }
      if (parsed.getRawPath() != null) {
        out.append(parsed.getRawPath());
      }
      return out.toString();
    } catch (URISyntaxException e) {
      return "<unparseable uri>";
    }
  }
}
