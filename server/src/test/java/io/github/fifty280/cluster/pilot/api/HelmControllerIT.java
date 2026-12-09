package io.github.fifty280.cluster.pilot.api;

import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.kubeconfigYaml;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.startMockServer;
import static org.assertj.core.api.Assertions.assertThat;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.shutdownQuietly;

import io.github.fifty280.cluster.pilot.cluster.ContextInfo;
import io.github.fifty280.cluster.pilot.cluster.CredentialSource;
import io.github.fifty280.cluster.pilot.helm.HelmFixtures;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.server.mock.KubernetesMockServer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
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
 * REQ-105.3 — helm read endpoints under {@code /api/clusters/{ctx}/helm}:
 * {@code GET .../releases} lists the latest revision per release and
 * {@code GET .../releases/{ns}/{name}} returns values + manifest + revision
 * history. An unknown context is denied with 404 — under hosted mode the
 * {@code /api/clusters/{ctx}} scope interceptor rejects unauthorized
 * contexts before this controller runs.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("local")
class HelmControllerIT {

  private static final Instant T1 = Instant.parse("2026-11-01T10:00:00Z");
  private static final Instant T2 = Instant.parse("2026-11-10T12:00:00Z");

  private static KubernetesMockServer server;
  private static KubernetesClient admin;

  @BeforeAll
  static void startServer() {
    server = startMockServer();
    admin = server.createClient();
  }

  @AfterAll
  static void stopServer() {
    admin.close();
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

  private void seedReleases() {
    String chartDefaults = "image:\n  tag: 1.0\nservice:\n  port: 80\n";
    String manifestV2 = """
        ---
        apiVersion: apps/v1
        kind: Deployment
        metadata:
          name: wordpress-web
          namespace: apps
        ---
        apiVersion: v1
        kind: Service
        metadata:
          name: wordpress-svc
          namespace: apps
        """;
    admin
        .secrets()
        .resource(
            HelmFixtures.releaseSecret(
                "apps", "wordpress", 1, "superseded", T1,
                "wordpress", "17.0.6",
                "image:\n  tag: 1.0\n", chartDefaults, "manifest-v1"))
        .create();
    admin
        .secrets()
        .resource(
            HelmFixtures.releaseSecret(
                "apps", "wordpress", 2, "deployed", T2,
                "wordpress", "17.0.6",
                "image:\n  tag: 2.0\n", chartDefaults, manifestV2))
        .create();
  }

  @Test
  void helm_list_and_detail_endpoints() {
    ResponseEntity<Map<String, Object>> connect =
        restTemplate.exchange(
            url("/api/clusters/ctx/connect"),
            HttpMethod.POST,
            new HttpEntity<>(Map.of()),
            new ParameterizedTypeReference<>() {});
    assertThat(connect.getStatusCode()).isEqualTo(HttpStatus.OK);
    seedReleases();

    ResponseEntity<List<Map<String, Object>>> list =
        restTemplate.exchange(
            url("/api/clusters/ctx/helm/releases"),
            HttpMethod.GET,
            null,
            new ParameterizedTypeReference<>() {});
    assertThat(list.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(list.getBody()).hasSize(1);
    assertThat(list.getBody().get(0))
        .containsEntry("name", "wordpress")
        .containsEntry("namespace", "apps")
        .containsEntry("chart", "wordpress")
        .containsEntry("chartVersion", "17.0.6")
        .containsEntry("revision", 2)
        .containsEntry("status", "deployed")
        .containsEntry("updated", "2026-11-10T12:00:00Z");

    ResponseEntity<List<Map<String, Object>>> listFiltered =
        restTemplate.exchange(
            url("/api/clusters/ctx/helm/releases?namespace=apps"),
            HttpMethod.GET,
            null,
            new ParameterizedTypeReference<>() {});
    assertThat(listFiltered.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(listFiltered.getBody()).hasSize(1);

    ResponseEntity<List<Map<String, Object>>> listEmpty =
        restTemplate.exchange(
            url("/api/clusters/ctx/helm/releases?namespace=other"),
            HttpMethod.GET,
            null,
            new ParameterizedTypeReference<>() {});
    assertThat(listEmpty.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(listEmpty.getBody()).isEmpty();

    ResponseEntity<Map<String, Object>> detail =
        restTemplate.exchange(
            url("/api/clusters/ctx/helm/releases/apps/wordpress"),
            HttpMethod.GET,
            null,
            new ParameterizedTypeReference<>() {});
    assertThat(detail.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat((String) detail.getBody().get("manifest")).contains("kind: Deployment");
    assertThat((String) detail.getBody().get("values")).contains("tag: 2.0");
    @SuppressWarnings("unchecked")
    Map<String, Object> release = (Map<String, Object>) detail.getBody().get("release");
    assertThat(release).containsEntry("revision", 2).containsEntry("status", "deployed");
    @SuppressWarnings("unchecked")
    List<Map<String, Object>> history =
        (List<Map<String, Object>>) detail.getBody().get("history");
    assertThat(history).hasSize(2);
    assertThat(history.get(0))
        .containsEntry("revision", 1)
        .containsEntry("status", "superseded");
    assertThat(history.get(1))
        .containsEntry("revision", 2)
        .containsEntry("status", "deployed");

    ResponseEntity<List<Map<String, Object>>> resources =
        restTemplate.exchange(
            url("/api/clusters/ctx/helm/releases/apps/wordpress/resources"),
            HttpMethod.GET,
            null,
            new ParameterizedTypeReference<>() {});
    assertThat(resources.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(resources.getBody()).hasSize(2);
    assertThat(resources.getBody().get(0))
        .containsEntry("kind", "Deployment")
        .containsEntry("pluralKind", "deployments")
        .containsEntry("name", "wordpress-web");
    assertThat(resources.getBody().get(1))
        .containsEntry("kind", "Service")
        .containsEntry("pluralKind", "services")
        .containsEntry("name", "wordpress-svc");

    ResponseEntity<Void> disconnect =
        restTemplate.postForEntity(url("/api/clusters/ctx/disconnect"), null, Void.class);
    assertThat(disconnect.getStatusCode()).isEqualTo(HttpStatus.NO_CONTENT);
  }

  @Test
  void unknown_context_is_denied() {
    ResponseEntity<String> list =
        restTemplate.getForEntity(url("/api/clusters/ghost/helm/releases"), String.class);
    assertThat(list.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);

    ResponseEntity<String> detail =
        restTemplate.getForEntity(
            url("/api/clusters/ghost/helm/releases/apps/wordpress"), String.class);
    assertThat(detail.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
  }

  @Test
  void unknown_release_is_404() {
    restTemplate.exchange(
        url("/api/clusters/ctx/connect"),
        HttpMethod.POST,
        new HttpEntity<>(Map.of()),
        new ParameterizedTypeReference<Map<String, Object>>() {});

    ResponseEntity<String> detail =
        restTemplate.getForEntity(
            url("/api/clusters/ctx/helm/releases/apps/ghost"), String.class);
    assertThat(detail.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);

    restTemplate.postForEntity(url("/api/clusters/ctx/disconnect"), null, Void.class);
  }
}
