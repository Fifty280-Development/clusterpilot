package io.github.fifty280.cluster.pilot;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.core.io.ClassPathResource;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.ActiveProfiles;

/**
 * REQ-001.1 — the built Angular application is embedded in the jar under
 * classpath:/static and served at `/`, including its hashed JS/CSS bundles.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("local")
class StaticAssetsIT {

  private static final Pattern ASSET_REF = Pattern.compile("(?:src|href)=\"([^\"]+)\"");

  @LocalServerPort int port;

  @Autowired LocalRestClient restTemplate;

  private String url(String path) {
    return "http://127.0.0.1:" + port + path;
  }

  @Test
  void indexHtmlIsOnTheClasspathAndServedAtRoot() {
    assertThat(new ClassPathResource("static/index.html").exists())
        .as("ui/dist output must be copied to classpath:/static")
        .isTrue();

    ResponseEntity<String> response = restTemplate.getForEntity(url("/"), String.class);

    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(response.getHeaders().getContentType().toString()).contains("text/html");
    assertThat(response.getBody()).contains("<div id=\"root\">");
  }

  @Test
  void hashedBundlesReferencedByIndexAreEmbeddedAndServed() {
    ResponseEntity<String> index = restTemplate.getForEntity(url("/"), String.class);
    assertThat(index.getBody()).isNotNull();

    List<String> assets = new ArrayList<>();
    Matcher matcher = ASSET_REF.matcher(index.getBody());
    while (matcher.find()) {
      String ref = matcher.group(1);
      if (ref.startsWith("http") || ref.startsWith("data:")) {
        continue;
      }
      if (ref.endsWith(".js") || ref.endsWith(".css")) {
        assets.add(ref.startsWith("/") ? ref.substring(1) : ref);
      }
    }

    assertThat(assets).as("index.html must reference at least one JS bundle").isNotEmpty();
    for (String asset : assets) {
      assertThat(new ClassPathResource("static/" + asset).exists())
          .as("asset %s referenced by index.html must be embedded under classpath:/static", asset)
          .isTrue();
      ResponseEntity<String> served = restTemplate.getForEntity(url("/" + asset), String.class);
      assertThat(served.getStatusCode()).as("GET /%s", asset).isEqualTo(HttpStatus.OK);
    }
  }
}
