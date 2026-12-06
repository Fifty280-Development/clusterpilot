package io.github.fifty280.cluster.pilot.api;

import static org.assertj.core.api.Assertions.assertThat;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import io.github.fifty280.cluster.pilot.hosted.MockOidcServer;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import io.github.fifty280.cluster.pilot.LocalRestClient;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

/**
 * Phase-2 capabilities endpoint (shared seam for REQ-101.4's UI leg and
 * REQ-106.5's disabled state): {@code GET /api/capabilities} reports the server
 * mode plus profile-derived feature availability. The path is deliberately not
 * under {@code /api/clusters/**} — it describes the server, not a connection,
 * so neither the mutation interceptor nor hosted context scoping applies.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("local")
class CapabilitiesIT {

  private static final ObjectMapper MAPPER = new ObjectMapper();

  @LocalServerPort int port;

  @Autowired LocalRestClient restTemplate;

  @Test
  void localMode_reportsPortForwardingAvailable() throws Exception {
    ResponseEntity<String> response =
        restTemplate.getForEntity(
            "http://127.0.0.1:" + port + "/api/capabilities", String.class);

    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
    JsonNode body = MAPPER.readTree(response.getBody());
    assertThat(body.get("mode").asString()).isEqualTo("local");
    assertThat(body.get("features").get("portForwarding").asBoolean()).isTrue();
  }
}

/**
 * Hosted leg — same endpoint under the hosted profile (see {@link
 * io.github.fifty280.cluster.pilot.hosted.HostedAuthIT} for the harness precedent): hosted auth
 * still applies globally, so the endpoint 401s unauthenticated callers and
 * reports {@code mode:'hosted'} with port-forwarding unavailable to an
 * authenticated principal.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("hosted")
class HostedCapabilitiesIT {

  private static final ObjectMapper MAPPER = new ObjectMapper();

  private static MockOidcServer oidc;

  @DynamicPropertySource
  static void hostedProperties(DynamicPropertyRegistry registry) {
    oidc = MockOidcServer.start();
    registry.add("clusterpilot.hosted.issuer-uri", oidc::issuer);
    registry.add("clusterpilot.hosted.client-id", () -> MockOidcServer.CLIENT_ID);
    registry.add("clusterpilot.hosted.client-secret", () -> "test-secret");
    registry.add("clusterpilot.hosted.audience", () -> MockOidcServer.CLIENT_ID);
    registry.add("clusterpilot.hosted.allowed-origins", () -> "http://localhost:4200");
    // REQ-014.3 — hosted boot requires a vault key + datasource; a test key and
    // a per-context in-memory H2 keep this hermetic.
    registry.add(
        "clusterpilot.hosted.vault.key",
        () ->
            java.util.Base64.getEncoder()
                .encodeToString("0123456789abcdef0123456789abcdef".getBytes()));
    registry.add(
        "spring.datasource.url",
        () -> "jdbc:h2:mem:hosted-capabilities-it-" + System.nanoTime() + ";DB_CLOSE_DELAY=-1");
  }

  @AfterAll
  static void stopOidc() {
    if (oidc != null) {
      oidc.shutdown();
    }
  }

  @LocalServerPort int port;

  @Autowired LocalRestClient restTemplate;

  private String api(String path) {
    return "http://127.0.0.1:" + port + path;
  }

  @Test
  void unauthenticated_capabilities_request_is_denied() {
    ResponseEntity<String> response =
        restTemplate.getForEntity(api("/api/capabilities"), String.class);
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.UNAUTHORIZED);
  }

  @Test
  void hostedMode_reportsPortForwardingUnavailable() throws Exception {
    HttpRequest request =
        HttpRequest.newBuilder(URI.create(api("/api/capabilities")))
            .header("Authorization", "Bearer " + oidc.bearerToken(MockOidcServer.USER_SUB))
            .build();
    HttpResponse<String> response =
        HttpClient.newHttpClient().send(request, HttpResponse.BodyHandlers.ofString());

    assertThat(response.statusCode()).isEqualTo(200);
    JsonNode body = MAPPER.readTree(response.body());
    assertThat(body.get("mode").asString()).isEqualTo("hosted");
    assertThat(body.get("features").get("portForwarding").asBoolean()).isFalse();
  }
}
