package io.github.fifty280.cluster.pilot.api;

import static org.assertj.core.api.Assertions.assertThat;

import tools.jackson.databind.JsonNode;
import io.github.fifty280.cluster.pilot.hosted.MockOidcServer;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import io.github.fifty280.cluster.pilot.LocalRestClient;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

/**
 * REQ-206.2/.3 — saved port-forward REST under the hosted profile.
 *
 * <p>CRUD is served in both profiles — the saved configs are per-user app
 * state ({@code saved_port_forwards} rows namespaced by the authenticated
 * principal), not cluster state. Two principals prove structural isolation:
 * user B cannot see, get, or delete user A's config, and a name collides
 * only within one owner's namespace.
 *
 * <p>Launch is unavailable under hosted like every port-forward op: the
 * {@code PortForwardService} bean is {@code @Profile("local")}, so
 * {@code POST /api/portforwards/saved/{name}/launch} must answer 404 —
 * unmapped/unavailable, never a 500 ({@code HostedPortForwardAbsentIT}
 * precedent for the cluster-scoped routes).
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("hosted")
class HostedSavedPortForwardsIT {

  private static final String USER_A = "user-a";
  private static final String USER_B = "user-b";

  private static MockOidcServer oidc;

  @DynamicPropertySource
  static void hostedProperties(DynamicPropertyRegistry registry) {
    oidc = MockOidcServer.start();
    registry.add("clusterpilot.hosted.issuer-uri", oidc::issuer);
    registry.add("clusterpilot.hosted.client-id", () -> MockOidcServer.CLIENT_ID);
    registry.add("clusterpilot.hosted.client-secret", () -> "test-secret");
    registry.add("clusterpilot.hosted.audience", () -> MockOidcServer.CLIENT_ID);
    registry.add("clusterpilot.hosted.allowed-origins", () -> "http://localhost:4200");
    registry.add(
        "clusterpilot.hosted.vault.key",
        () -> Base64.getEncoder().encodeToString("0123456789abcdef0123456789abcdef".getBytes()));
    registry.add(
        "spring.datasource.url",
        () -> "jdbc:h2:mem:hosted-saved-pf-it-" + System.nanoTime() + ";DB_CLOSE_DELAY=-1");
  }

  @AfterAll
  static void stopOidc() {
    if (oidc != null) {
      oidc.shutdown();
    }
  }

  @LocalServerPort int port;

  @Autowired LocalRestClient restTemplate;
  @Autowired JdbcTemplate jdbc;

  @BeforeEach
  void clean() {
    jdbc.update("DELETE FROM saved_port_forwards");
  }

  private String api(String path) {
    return "http://127.0.0.1:" + port + path;
  }

  private static HttpHeaders userHeaders(String user) {
    HttpHeaders headers = new HttpHeaders();
    headers.add(
        "Authorization",
        "Bearer " + oidc.bearerToken(user, Map.of("groups", List.of("team-x"))));
    return headers;
  }

  private static Map<String, Object> configBody(String name) {
    return Map.of(
        "name", name,
        "context", "ctx",
        "kind", "service",
        "namespace", "pf",
        "target", "web-svc",
        "remotePort", 80);
  }

  private ResponseEntity<JsonNode> save(String user, Map<String, ?> body) {
    return restTemplate.exchange(
        api("/api/portforwards/saved"),
        HttpMethod.POST,
        new HttpEntity<>(body, userHeaders(user)),
        JsonNode.class);
  }

  private ResponseEntity<JsonNode> list(String user) {
    return restTemplate.exchange(
        api("/api/portforwards/saved"),
        HttpMethod.GET,
        new HttpEntity<>(userHeaders(user)),
        JsonNode.class);
  }

  private ResponseEntity<JsonNode> get(String user, String name) {
    return restTemplate.exchange(
        api("/api/portforwards/saved/" + name),
        HttpMethod.GET,
        new HttpEntity<>(userHeaders(user)),
        JsonNode.class);
  }

  private ResponseEntity<JsonNode> delete(String user, String name) {
    return restTemplate.exchange(
        api("/api/portforwards/saved/" + name),
        HttpMethod.DELETE,
        new HttpEntity<>(userHeaders(user)),
        JsonNode.class);
  }

  private ResponseEntity<JsonNode> launch(String user, String name) {
    return restTemplate.exchange(
        api("/api/portforwards/saved/" + name + "/launch"),
        HttpMethod.POST,
        new HttpEntity<>(userHeaders(user)),
        JsonNode.class);
  }

  @Test
  void crud_round_trip_for_authenticated_user() {
    ResponseEntity<JsonNode> created = save(USER_A, configBody("web"));
    assertThat(created.getStatusCode()).isEqualTo(HttpStatus.CREATED);
    assertThat(created.getBody()).isNotNull();
    assertThat(created.getBody().get("name").asString()).isEqualTo("web");
    assertThat(created.getBody().get("kind").asString()).isEqualTo("service");

    assertThat(list(USER_A).getBody()).hasSize(1);
    assertThat(list(USER_A).getBody().get(0).get("name").asString()).isEqualTo("web");
    assertThat(get(USER_A, "web").getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(delete(USER_A, "web").getStatusCode()).isEqualTo(HttpStatus.NO_CONTENT);
    assertThat(get(USER_A, "web").getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
  }

  @Test
  void configs_are_isolated_per_user() {
    save(USER_A, configBody("web"));

    // B sees none of A's saved configs — existence is not leaked.
    assertThat(list(USER_B).getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(list(USER_B).getBody()).isEmpty();
    assertThat(get(USER_B, "web").getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
    assertThat(delete(USER_B, "web").getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);

    // The same name is only unique within one owner's namespace.
    assertThat(save(USER_B, configBody("web")).getStatusCode()).isEqualTo(HttpStatus.CREATED);
    assertThat(get(USER_A, "web").getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(list(USER_A).getBody()).hasSize(1);
    assertThat(list(USER_B).getBody()).hasSize(1);
  }

  @Test
  void duplicate_name_within_one_owner_is_409() {
    save(USER_A, configBody("web"));
    assertThat(save(USER_A, configBody("web")).getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
  }

  @Test
  void launch_is_unavailable_under_hosted() {
    save(USER_A, configBody("web"));

    // PortForwardService is @Profile("local") — launch must degrade to the
    // same 404 all pf ops give under hosted, never a 500.
    ResponseEntity<JsonNode> response = launch(USER_A, "web");
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
  }

  @Test
  void unauthenticated_request_is_401() {
    assertThat(
            restTemplate
                .exchange(api("/api/portforwards/saved"), HttpMethod.GET, null, String.class)
                .getStatusCode())
        .isEqualTo(HttpStatus.UNAUTHORIZED);
  }
}
