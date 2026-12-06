package io.github.fifty280.cluster.pilot.api;

import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.kubeconfigYaml;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.startMockServer;
import static org.assertj.core.api.Assertions.assertThat;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.shutdownQuietly;

import io.github.fifty280.cluster.pilot.hosted.MockOidcServer;
import io.github.fifty280.cluster.pilot.hosted.authz.VisibleContextCache;
import io.fabric8.kubernetes.client.server.mock.KubernetesMockServer;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import io.github.fifty280.cluster.pilot.LocalRestClient;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.core.io.ByteArrayResource;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.util.LinkedMultiValueMap;
import org.springframework.util.MultiValueMap;

/**
 * REQ-101.4 (server leg) — hosted mode exposes no port-forward endpoints.
 * {@code PortForwardsController} is {@code @Profile("local")}, so under
 * hosted the mappings simply don't exist: a request for
 * {@code /api/clusters/{ctx}/portforwards} answers {@code 404} —
 * "unmapped/denied" as required, never a reachable tunnel.
 *
 * <p>Two legs are proven: a caller whose visible set <em>contains</em> the
 * named context still gets 404 (nothing is mapped — the absence is not an
 * authorization artifact), and a caller naming an invisible context gets
 * the same flat 404 the hosted authz interceptor uses everywhere.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("hosted")
class HostedPortForwardAbsentIT {

  private static final String USER_A = "user-a";

  private static MockOidcServer oidc;
  private static KubernetesMockServer cluster;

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
        () -> "jdbc:h2:mem:hosted-pf-absent-it-" + System.nanoTime() + ";DB_CLOSE_DELAY=-1");
  }

  @BeforeAll
  static void startClusters() {
    cluster = startMockServer();
  }

  @AfterAll
  static void stopAll() {
    shutdownQuietly(cluster);
    if (oidc != null) {
      oidc.shutdown();
    }
  }

  @LocalServerPort int port;

  @Autowired LocalRestClient restTemplate;
  @Autowired JdbcTemplate jdbc;
  @Autowired VisibleContextCache visibleContexts;

  @BeforeEach
  void clean() {
    jdbc.update("DELETE FROM user_kubeconfigs");
    visibleContexts.invalidateAll();
  }

  private String api(String path) {
    return "http://127.0.0.1:" + port + path;
  }

  private static HttpHeaders userAHeaders() {
    HttpHeaders headers = new HttpHeaders();
    headers.add(
        "Authorization",
        "Bearer " + oidc.bearerToken(USER_A, Map.of("groups", List.of("team-x"))));
    return headers;
  }

  private void upload(HttpHeaders headers, String name, String kubeconfigYaml) {
    HttpHeaders multipart = new HttpHeaders();
    multipart.putAll(headers);
    multipart.setContentType(MediaType.MULTIPART_FORM_DATA);
    MultiValueMap<String, Object> body = new LinkedMultiValueMap<>();
    body.add("name", name);
    body.add(
        "file",
        new ByteArrayResource(kubeconfigYaml.getBytes(StandardCharsets.UTF_8)) {
          @Override
          public String getFilename() {
            return "kubeconfig.yaml";
          }
        });
    ResponseEntity<String> response =
        restTemplate.postForEntity(
            api("/api/kubeconfigs"), new HttpEntity<>(body, multipart), String.class);
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CREATED);
  }

  private ResponseEntity<String> request(
      HttpHeaders headers, HttpMethod method, String path, Object body) {
    return restTemplate.exchange(
        api(path), method, new HttpEntity<>(body, headers), String.class);
  }

  private void assertPortForwardRoutesAbsent(HttpHeaders headers, String context) {
    Map<String, Object> createBody =
        Map.of(
            "kind", "pods",
            "namespace", "ns",
            "name", "p",
            "remotePort", 8080);
    assertThat(
            request(
                    headers,
                    HttpMethod.POST,
                    "/api/clusters/" + context + "/portforwards",
                    createBody)
                .getStatusCode())
        .as("POST %s/portforwards must not be mapped under hosted", context)
        .isEqualTo(HttpStatus.NOT_FOUND);
    assertThat(
            request(
                    headers,
                    HttpMethod.GET,
                    "/api/clusters/" + context + "/portforwards",
                    null)
                .getStatusCode())
        .as("GET %s/portforwards must not be mapped under hosted", context)
        .isEqualTo(HttpStatus.NOT_FOUND);
    assertThat(
            request(
                    headers,
                    HttpMethod.DELETE,
                    "/api/clusters/" + context + "/portforwards/tunnel-1",
                    null)
                .getStatusCode())
        .as("DELETE %s/portforwards/{id} must not be mapped under hosted", context)
        .isEqualTo(HttpStatus.NOT_FOUND);
  }

  @Test
  void portforward_routes_unmapped_for_caller_owning_the_context() {
    // A uploads a kubeconfig naming "ctx" → the context is inside A's
    // visible set, so the hosted authz interceptor passes the request
    // through — and it still 404s because no pf mapping exists under
    // hosted. This is the "unmapped, not merely denied" leg.
    upload(userAHeaders(), "a-config", kubeconfigYaml("ctx", cluster.url("/")));

    assertPortForwardRoutesAbsent(userAHeaders(), "ctx");
  }

  @Test
  void portforward_routes_denied_for_invisible_context() {
    // A names a context outside their visible set → the hosted authz
    // interceptor's flat 404 — an invisible context is indistinguishable
    // from an unmapped route, which is exactly the required degradation.
    assertPortForwardRoutesAbsent(userAHeaders(), "ghost-ctx");
  }
}
