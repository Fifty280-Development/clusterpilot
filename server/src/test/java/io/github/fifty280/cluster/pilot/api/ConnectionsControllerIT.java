package io.github.fifty280.cluster.pilot.api;

import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.kubeconfigYaml;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.startMockServer;
import static org.assertj.core.api.Assertions.assertThat;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.shutdownQuietly;

import io.github.fifty280.cluster.pilot.cluster.ContextInfo;
import io.github.fifty280.cluster.pilot.cluster.CredentialSource;
import io.fabric8.kubernetes.client.server.mock.KubernetesMockServer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import io.github.fifty280.cluster.pilot.LocalRestClient;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.ActiveProfiles;

/**
 * Connections API (REQ-002.2): GET /api/clusters lists managed connections;
 * POST connect/disconnect drive the manager. The credential source is replaced
 * by a test double pointing at the mock API server.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("local")
class ConnectionsControllerIT {

  private static KubernetesMockServer server;

  @BeforeAll
  static void startServer() {
    server = startMockServer();
  }

  @AfterAll
  static void stopServer() {
    shutdownQuietly(server);
  }

  @TestConfiguration
  static class StubCredentialSourceConfig {
    @Bean
    @Primary
    CredentialSource stubCredentialSource() {
      return new CredentialSource() {
        @Override
        public List<ContextInfo> contexts() {
          return List.of(new ContextInfo("ctx", server.url("/"), true));
        }

        @Override
        public Optional<byte[]> kubeconfig(String contextName) {
          return "ctx".equals(contextName)
              ? Optional.of(
                  kubeconfigYaml("ctx", server.url("/")).getBytes(StandardCharsets.UTF_8))
              : Optional.empty();
        }
      };
    }
  }

  @LocalServerPort int port;

  @Autowired LocalRestClient restTemplate;

  private String url(String path) {
    return "http://127.0.0.1:" + port + path;
  }

  @Test
  void connectListDisconnectLifecycle() {
    // connect with PROTECTED
    ResponseEntity<Map<String, Object>> connect =
        restTemplate.exchange(
            url("/api/clusters/ctx/connect"),
            HttpMethod.POST,
            new HttpEntity<>(Map.of("protection", "PROTECTED")),
            new ParameterizedTypeReference<>() {});
    assertThat(connect.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(connect.getBody())
        .containsEntry("context", "ctx")
        .containsEntry("status", "CONNECTED")
        .containsEntry("protection", "PROTECTED");

    // listed
    ResponseEntity<List<Map<String, Object>>> list =
        restTemplate.exchange(
            url("/api/clusters"),
            HttpMethod.GET,
            null,
            new ParameterizedTypeReference<>() {});
    assertThat(list.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(list.getBody()).hasSize(1);
    assertThat(list.getBody().get(0))
        .containsEntry("id", "ctx")
        .containsEntry("status", "CONNECTED");

    // disconnect
    ResponseEntity<Void> disconnect =
        restTemplate.postForEntity(url("/api/clusters/ctx/disconnect"), null, Void.class);
    assertThat(disconnect.getStatusCode()).isEqualTo(HttpStatus.NO_CONTENT);

    ResponseEntity<List<Map<String, Object>>> after =
        restTemplate.exchange(
            url("/api/clusters"),
            HttpMethod.GET,
            null,
            new ParameterizedTypeReference<>() {});
    assertThat(after.getBody()).isEmpty();
  }

  @Test
  void connectDefaultsProtectionToOpen() {
    ResponseEntity<Map<String, Object>> connect =
        restTemplate.exchange(
            url("/api/clusters/ctx/connect"),
            HttpMethod.POST,
            new HttpEntity<>(Map.of()),
            new ParameterizedTypeReference<>() {});
    assertThat(connect.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(connect.getBody()).containsEntry("protection", "OPEN");
    restTemplate.postForEntity(url("/api/clusters/ctx/disconnect"), null, Void.class);
  }

  @Test
  void unknownContextAndDisconnectErrors() {
    ResponseEntity<String> connect =
        restTemplate.postForEntity(
            url("/api/clusters/ghost/connect"), Map.of(), String.class);
    assertThat(connect.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);

    ResponseEntity<String> disconnect =
        restTemplate.postForEntity(
            url("/api/clusters/ghost/disconnect"), null, String.class);
    assertThat(disconnect.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
  }
}
