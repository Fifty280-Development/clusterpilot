package io.github.fifty280.cluster.pilot.authz;

import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.kubeconfigYaml;
import static org.assertj.core.api.Assertions.assertThat;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.shutdownQuietly;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import io.github.fifty280.cluster.pilot.cluster.ContextInfo;
import io.github.fifty280.cluster.pilot.cluster.CredentialSource;
import io.fabric8.kubernetes.client.server.mock.KubernetesCrudDispatcher;
import io.fabric8.kubernetes.client.server.mock.KubernetesMockServer;
import io.fabric8.mockwebserver.Context;
import io.fabric8.mockwebserver.MockWebServer;
import io.fabric8.mockwebserver.http.Dispatcher;
import io.fabric8.mockwebserver.http.MockResponse;
import io.fabric8.mockwebserver.http.RecordedRequest;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentLinkedQueue;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import io.github.fifty280.cluster.pilot.LocalRestClient;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.ActiveProfiles;

/**
 * REQ-906 — {@code GET /api/clusters/{ctx}/can-i}. Wire-level gates against
 * the mock API server: the endpoint POSTs a SelfSubjectAccessReview whose
 * {@code spec.resourceAttributes} carry verb/resource/subresource/namespace/
 * name verbatim, and the review's status maps back onto {@code {allowed,
 * reason?, evaluationError?}}. Error gates: 400 on a missing verb/resource,
 * 404 on an unknown context, upstream non-4xx → 502 (standard 4xx mirrored).
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("local")
class CanIControllerIT {

  private static final ObjectMapper JSON = new ObjectMapper();

  private static KubernetesMockServer cluster;

  /** Parsed bodies of every SSAR POST the mock API server received. */
  private static final ConcurrentLinkedQueue<JsonNode> SSAR_BODIES =
      new ConcurrentLinkedQueue<>();

  /** The SSAR JSON body the mock returns for a create — the verdict under test. */
  private static volatile String verdictBody;

  /**
   * When non-null, the SSAR POST is answered with a Kubernetes {@code Status}
   * failure carrying this code — simulating an upstream API-server error.
   */
  private static volatile Integer forcedStatus;

  /**
   * Answers SSAR creates with the canned verdict (or the forced failure) and
   * snapshots each request body via the non-destructive {@code getBytes()} —
   * the CRUD dispatcher drains the shared body buffer, so the body must be
   * captured here. Everything else (the {@code /version} probe, health
   * checks) delegates to the real CRUD dispatcher.
   */
  private static final class CanIDispatcher extends Dispatcher {
    private final Dispatcher delegate = new KubernetesCrudDispatcher();

    @Override
    public MockResponse dispatch(RecordedRequest request) {
      if ("POST".equalsIgnoreCase(request.getMethod())
          && request.getPath() != null
          && request.getPath().endsWith("/selfsubjectaccessreviews")) {
        byte[] body = request.getBody() == null ? new byte[0] : request.getBody().getBytes();
        try {
          SSAR_BODIES.add(JSON.readTree(new String(body, StandardCharsets.UTF_8)));
        } catch (Exception e) {
          throw new IllegalStateException("SSAR request body not JSON", e);
        }
        Integer forced = forcedStatus;
        if (forced != null) {
          return new MockResponse()
              .setResponseCode(forced)
              .addHeader("Content-Type", "application/json")
              .setBody(
                  "{\"kind\":\"Status\",\"apiVersion\":\"v1\",\"status\":\"Failure\","
                      + "\"message\":\"forced upstream failure\",\"code\":"
                      + forced
                      + "}");
        }
        return new MockResponse()
            .setResponseCode(201)
            .addHeader("Content-Type", "application/json")
            .setBody(verdictBody);
      }
      return delegate.dispatch(request);
    }

    @Override
    public void shutdown() {
      delegate.shutdown();
    }
  }

  @BeforeAll
  static void startCluster() {
    cluster =
        new KubernetesMockServer(
            new Context(),
            new MockWebServer(),
            new LinkedHashMap<>(),
            new CanIDispatcher(),
            false);
    cluster.start();
  }

  @AfterAll
  static void stopCluster() {
    shutdownQuietly(cluster);
  }

  @TestConfiguration
  static class TestBeans {

    @Bean
    @Primary
    CredentialSource stubCredentialSource() {
      return new CredentialSource() {
        @Override
        public List<ContextInfo> contexts() {
          return List.of(new ContextInfo("ctx", cluster.url("/"), true));
        }

        @Override
        public Optional<byte[]> kubeconfig(String contextName) {
          return "ctx".equals(contextName)
              ? Optional.of(
                  kubeconfigYaml("ctx", cluster.url("/")).getBytes(StandardCharsets.UTF_8))
              : Optional.empty();
        }
      };
    }
  }

  @LocalServerPort int port;
  @Autowired LocalRestClient rest;

  @BeforeEach
  void connectCluster() {
    SSAR_BODIES.clear();
    forcedStatus = null;
    verdictBody = verdictJson(true, null, null);
    rest.postForEntity(
        url("/api/clusters/ctx/connect"), Map.of("protection", "OPEN"), String.class);
  }

  @AfterEach
  void tearDown() {
    forcedStatus = null;
    try {
      rest.postForEntity(url("/api/clusters/ctx/disconnect"), null, String.class);
    } catch (RuntimeException ignored) {
      // already disconnected by the test
    }
  }

  private String url(String path) {
    return "http://127.0.0.1:" + port + path;
  }

  private static String verdictJson(boolean allowed, String reason, String evaluationError) {
    Map<String, Object> status = new LinkedHashMap<>();
    status.put("allowed", allowed);
    if (reason != null) {
      status.put("reason", reason);
    }
    if (evaluationError != null) {
      status.put("evaluationError", evaluationError);
    }
    try {
      return JSON.writeValueAsString(
          Map.of(
              "kind", "SelfSubjectAccessReview",
              "apiVersion", "authorization.k8s.io/v1",
              "status", status));
    } catch (Exception e) {
      throw new IllegalStateException(e);
    }
  }

  private ResponseEntity<JsonNode> canI(String query) {
    return rest.getForEntity(url("/api/clusters/ctx/can-i" + query), JsonNode.class);
  }

  /**
   * REQ-906.1 gate: the endpoint POSTs a SelfSubjectAccessReview carrying the
   * query's verb/resource/subresource/namespace/name verbatim, and the
   * review's verdict maps onto {@code {allowed, reason?}}.
   */
  @Test
  void postsSsarAndReturnsVerdict() {
    verdictBody = verdictJson(true, "RBAC: allowed by test", null);

    ResponseEntity<JsonNode> response =
        canI("?verb=get&resource=pods&subresource=log&namespace=team-a&name=web-1");

    assertThat(response.getStatusCode())
        .as("can-i 200 (body: %s)", response.getBody())
        .isEqualTo(HttpStatus.OK);
    JsonNode verdict = response.getBody();
    assertThat(verdict.get("allowed").asBoolean()).isTrue();
    assertThat(verdict.get("reason").asString()).isEqualTo("RBAC: allowed by test");
    assertThat(verdict.has("evaluationError"))
        .as("absent evaluationError is omitted (NON_NULL)")
        .isFalse();

    assertThat(SSAR_BODIES)
        .as("a SelfSubjectAccessReview POST reached the API server")
        .isNotEmpty();
    JsonNode attributes = SSAR_BODIES.peek().at("/spec/resourceAttributes");
    assertThat(attributes.get("verb").asString()).isEqualTo("get");
    assertThat(attributes.get("resource").asString()).isEqualTo("pods");
    assertThat(attributes.get("subresource").asString()).isEqualTo("log");
    assertThat(attributes.get("namespace").asString()).isEqualTo("team-a");
    assertThat(attributes.get("name").asString()).isEqualTo("web-1");
  }

  /** A denied verdict passes through verbatim: allowed:false + reason + evaluationError. */
  @Test
  void deniedVerdictPassesThrough() {
    verdictBody =
        verdictJson(false, "RBAC: user cannot list pods", "authorizer unavailable");

    ResponseEntity<JsonNode> response = canI("?verb=list&resource=pods&namespace=team-a");

    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
    JsonNode verdict = response.getBody();
    assertThat(verdict.get("allowed").asBoolean()).isFalse();
    assertThat(verdict.get("reason").asString()).isEqualTo("RBAC: user cannot list pods");
    assertThat(verdict.get("evaluationError").asString()).isEqualTo("authorizer unavailable");

    // Optional attributes not given are absent/blank in the review spec.
    JsonNode attributes = SSAR_BODIES.peek().at("/spec/resourceAttributes");
    assertThat(attributes.path("subresource").isString()).isFalse();
    assertThat(attributes.path("name").isString()).isFalse();
  }

  /** REQ-906.1 gate: missing verb or resource is a 400 with {"error": …}. */
  @Test
  void missingVerbOrResourceRejected() {
    ResponseEntity<JsonNode> noVerb = canI("?resource=pods");
    assertThat(noVerb.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    assertThat(noVerb.getBody().get("error").asString()).contains("verb");

    ResponseEntity<JsonNode> noResource = canI("?verb=get");
    assertThat(noResource.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    assertThat(noResource.getBody().get("error").asString()).contains("resource");

    assertThat(SSAR_BODIES)
        .as("a rejected request must never reach the API server")
        .isEmpty();
  }

  /** REQ-906.1 gate: an unconnected context is 404. */
  @Test
  void unknownContextReturns404() {
    ResponseEntity<JsonNode> response =
        rest.getForEntity(
            url("/api/clusters/ghost/can-i?verb=get&resource=pods"), JsonNode.class);
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
    assertThat(response.getBody().get("error").asString()).contains("ghost");
  }

  /** REQ-906.1 gate: an upstream non-4xx becomes 502. */
  @Test
  void upstreamNon4xxBecomes502() {
    forcedStatus = 500;
    ResponseEntity<JsonNode> response = canI("?verb=get&resource=pods");
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_GATEWAY);
    assertThat(response.getBody().has("error")).isTrue();
  }

  /** Convention (YamlController): a standard upstream 4xx is mirrored verbatim. */
  @Test
  void upstream4xxMirrored() {
    forcedStatus = 403;
    ResponseEntity<JsonNode> response = canI("?verb=get&resource=pods");
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);
  }
}
