package io.github.fifty280.cluster.pilot;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.ActiveProfiles;

/**
 * REQ-001.4 — SPA fallback: any non-API GET path must serve index.html so that
 * Angular client-side routes survive reloads and deep links. /api/** must never
 * fall back to index.html.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("local")
class SpaFallbackIT {

  @LocalServerPort int port;

  @Autowired LocalRestClient restTemplate;

  private String url(String path) {
    return "http://127.0.0.1:" + port + path;
  }

  @Test
  void deepClientRouteReturnsIndexHtml() {
    ResponseEntity<String> response =
        restTemplate.getForEntity(url("/clusters/some-context/pods"), String.class);

    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(response.getHeaders().getContentType().toString()).contains("text/html");
    assertThat(response.getBody()).contains("<div id=\"root\">");
  }

  @Test
  void indexHtmlServedWithNoCacheHeader() {
    // REQ-001.4 — the HTML shell must revalidate every load: hashed asset
    // references change per build, so a stale cached index.html strands the
    // browser on an old bundle (observed: missing UI after redeploy).
    for (String path : new String[] {"/", "/clusters/some-context/pods", "/contexts"}) {
      ResponseEntity<String> response = restTemplate.getForEntity(url(path), String.class);

      assertThat(response.getHeaders().getContentType().toString())
          .as(path + " serves the SPA shell")
          .contains("text/html");
      assertThat(response.getHeaders().getCacheControl())
          .as(path + " must carry Cache-Control: no-cache")
          .contains("no-cache");
    }
  }

  @Test
  void hashedAssetsGetImmutableCacheHeader() {
    // Hashed bundles are content-addressed — they should cache forever, not
    // revalidate on every load like the HTML shell.
    ResponseEntity<String> index = restTemplate.getForEntity(url("/"), String.class);
    assertThat(index.getBody()).isNotNull();
    java.util.regex.Matcher m =
        java.util.regex.Pattern.compile("src=\"([^\"]+\\.js)\"").matcher(index.getBody());
    assertThat(m.find()).as("index references a hashed JS bundle").isTrue();

    String assetPath = m.group(1).startsWith("/") ? m.group(1) : "/" + m.group(1);
    ResponseEntity<String> asset = restTemplate.getForEntity(url(assetPath), String.class);

    assertThat(asset.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(asset.getHeaders().getCacheControl())
        .as("hashed asset must carry a long immutable cache policy")
        .contains("immutable")
        .contains("max-age");
    assertThat(asset.getHeaders().getCacheControl()).doesNotContain("no-cache");
  }

  @Test
  void apiResponsesKeepNoCacheSemantics() {
    // Dynamic API data must not pick up the immutable asset policy.
    ResponseEntity<String> health = restTemplate.getForEntity(url("/api/health"), String.class);
    assertThat(health.getHeaders().getCacheControl()).contains("no-cache");
  }

  @Test
  void apiEndpointsReturnJsonNotIndexHtml() {
    ResponseEntity<String> health =
        restTemplate.getForEntity(url("/api/health"), String.class);

    assertThat(health.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(health.getHeaders().getContentType().toString()).contains("application/json");
    assertThat(health.getBody()).contains("\"status\":\"UP\"");
    assertThat(health.getBody()).doesNotContain("<div id=\"root\">");
  }

  @Test
  void unknownApiPathNeverFallsBackToIndexHtml() {
    ResponseEntity<String> response =
        restTemplate.getForEntity(url("/api/no-such-endpoint"), String.class);

    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
    assertThat(response.getBody() == null ? "" : response.getBody())
        .doesNotContain("<div id=\"root\">");
  }
}
