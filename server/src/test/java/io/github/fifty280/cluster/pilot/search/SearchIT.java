package io.github.fifty280.cluster.pilot.search;

import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.await;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.kubeconfigYaml;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.startMockServer;
import static io.github.fifty280.cluster.pilot.crd.CrdFixtures.widgetCr;
import static io.github.fifty280.cluster.pilot.crd.CrdFixtures.widgetCrd;
import static org.assertj.core.api.Assertions.assertThat;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.shutdownQuietly;

import tools.jackson.databind.JsonNode;
import io.github.fifty280.cluster.pilot.cluster.ClusterConnectionManager;
import io.github.fifty280.cluster.pilot.cluster.ConnectionOwnerResolver;
import io.github.fifty280.cluster.pilot.cluster.ContextInfo;
import io.github.fifty280.cluster.pilot.cluster.CredentialSource;
import io.github.fifty280.cluster.pilot.cluster.model.ProtectionState;
import io.github.fifty280.cluster.pilot.crd.CrdDiscoveryService;
import io.github.fifty280.cluster.pilot.resource.KindRegistry;
import io.fabric8.kubernetes.api.model.ConfigMapBuilder;
import io.fabric8.kubernetes.api.model.PodBuilder;
import io.fabric8.kubernetes.api.model.ServiceBuilder;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.dsl.base.ResourceDefinitionContext;
import io.fabric8.kubernetes.client.server.mock.KubernetesMockServer;
import io.fabric8.mockwebserver.http.RecordedRequest;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;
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
 * REQ-201.1 — {@code GET /api/clusters/{ctx}/search?q=&kinds=&limit=} answers
 * resource-name hits for the command palette by scanning the context's
 * informer caches only. Bounded (default 50, max 100), each hit carries
 * {@code {context, kind, namespace, name}} with {@code kind} being the
 * registry key verbatim; empty {@code q} is an empty list, never a dump.
 * The no-fan-out gate: once informers are warm, repeated queries must not
 * issue a single additional API call.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("local")
class SearchIT {

  private static final Duration TIMEOUT = Duration.ofSeconds(15);

  private static KubernetesMockServer cluster;

  /** Every request the mock API server received, drained in the background. */
  private static final ConcurrentLinkedQueue<RecordedRequest> REQUESTS =
      new ConcurrentLinkedQueue<>();
  private static Thread requestDrainer;

  @BeforeAll
  static void startCluster() {
    cluster = startMockServer();
    requestDrainer = new Thread(SearchIT::drainRequests, "search-request-drainer");
    requestDrainer.setDaemon(true);
    requestDrainer.start();
  }

  @AfterAll
  static void stopCluster() {
    requestDrainer.interrupt();
    shutdownQuietly(cluster);
  }

  private static void drainRequests() {
    try {
      while (true) {
        RecordedRequest request = cluster.takeRequest(1, TimeUnit.SECONDS);
        if (request != null) {
          REQUESTS.add(request);
        }
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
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
  @Autowired KindRegistry registry;
  @Autowired CrdDiscoveryService discovery;
  @Autowired ClusterConnectionManager connections;

  private KubernetesClient admin;

  /**
   * One ctx session for the whole class: connect() is idempotent per
   * {@code (owner, context)}, so after the first test this is a cheap
   * no-op. Keeping the session — rather than reconnecting per test — avoids
   * tearing down and re-establishing ~26 informer watch streams per test;
   * the mock's watch handlers linger ({@code timeoutSeconds=600}) and
   * eventually starve the next connect's {@code /version} probe.
   */
  @BeforeEach
  void connectCluster() {
    admin = cluster.createClient();
    await(
        "ctx connected",
        TIMEOUT,
        () -> {
          rest.postForEntity(
              url("/api/clusters/ctx/connect"), Map.of("protection", "OPEN"), String.class);
          return connections.session("ctx").isPresent();
        });
    assertThat(connections.session("ctx").get().protection()).isEqualTo(ProtectionState.OPEN);
  }

  @AfterEach
  void tearDown() {
    // Best-effort CRD cleanup — the mock cluster is shared across tests.
    try {
      admin
          .apiextensions()
          .v1()
          .customResourceDefinitions()
          .withName("widgets.example.com")
          .delete();
    } catch (RuntimeException ignored) {
      // no CRD was created by this test
    }
    admin.close();
    // The ctx session stays connected for the next test; the Spring
    // context's DisposableBean teardown closes it at class end.
  }

  // ------------------------------------------------------------------ helpers

  private String url(String path) {
    return "http://127.0.0.1:" + port + path;
  }

  private JsonNode search(String queryString) {
    String path = "/api/clusters/ctx/search" + (queryString == null ? "" : "?" + queryString);
    ResponseEntity<JsonNode> response = rest.getForEntity(url(path), JsonNode.class);
    assertThat(response.getStatusCode())
        .as("GET %s -> 2xx (body: %s)", path, response.getBody())
        .isEqualTo(HttpStatus.OK);
    assertThat(response.getBody()).as("search returns an array").isNotNull();
    assertThat(response.getBody().isArray()).isTrue();
    return response.getBody();
  }

  private static Stream<JsonNode> hits(JsonNode array) {
    return StreamSupport.stream(array.spliterator(), false);
  }

  private static List<String> names(JsonNode array) {
    return hits(array).map(h -> h.get("name").asString()).toList();
  }

  /** Repeatedly queries until every expected name appears, then returns the hits. */
  private JsonNode searchAwaiting(String queryString, String... expectedNames) {
    JsonNode[] result = new JsonNode[1];
    await(
        "search " + queryString + " returns " + Arrays.toString(expectedNames),
        TIMEOUT,
        () -> {
          result[0] = search(queryString);
          return names(result[0]).containsAll(Arrays.asList(expectedNames));
        });
    return result[0];
  }

  private void createPod(String name, String namespace) {
    admin
        .pods()
        .inNamespace(namespace)
        .resource(
            new PodBuilder()
                .withNewMetadata()
                .withName(name)
                .withNamespace(namespace)
                .endMetadata()
                .withNewSpec()
                .addNewContainer()
                .withName("app")
                .withImage("img")
                .endContainer()
                .endSpec()
                .build())
        .create();
  }

  private void createConfigMap(String name, String namespace) {
    admin
        .configMaps()
        .inNamespace(namespace)
        .resource(
            new ConfigMapBuilder()
                .withNewMetadata()
                .withName(name)
                .withNamespace(namespace)
                .endMetadata()
                .build())
        .create();
  }

  /**
   * Live read calls against the mock API server — list/get traffic only.
   * Watch streams ({@code watch=true}) and the {@code /version} health probe
   * are excluded; a fan-out bug shows up here as new calls per query.
   */
  private static long resourceApiCalls() {
    return REQUESTS.stream()
        .filter(r -> "GET".equalsIgnoreCase(r.getMethod()))
        .filter(
            r ->
                r.getPath() != null
                    && r.getPath().startsWith("/api")
                    && !r.getPath().contains("watch=true"))
        .count();
  }

  private static void sleep(long millis) {
    try {
      Thread.sleep(millis);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  // ------------------------------------------------------------------ tests

  /**
   * The TDD-seed test: pods {@code nginx-a}/{@code web-b} + service
   * {@code nginx-svc}; {@code q=ngin} matches across kinds, skipping
   * {@code web-b}. Each hit carries the routing fields.
   */
  @Test
  void search_matches_names_across_kinds() {
    createPod("nginx-a", "srch");
    createPod("web-b", "srch");
    admin
        .services()
        .inNamespace("srch")
        .resource(
            new ServiceBuilder()
                .withNewMetadata()
                .withName("nginx-svc")
                .withNamespace("srch")
                .endMetadata()
                .withNewSpec()
                .addNewPort()
                .withPort(80)
                .endPort()
                .endSpec()
                .build())
        .create();

    JsonNode result = searchAwaiting("q=ngin", "nginx-a", "nginx-svc");

    assertThat(names(result)).contains("nginx-a", "nginx-svc").doesNotContain("web-b");

    JsonNode pod =
        hits(result)
            .filter(h -> "nginx-a".equals(h.get("name").asString()))
            .findFirst()
            .orElseThrow();
    assertThat(pod.get("context").asString()).isEqualTo("ctx");
    assertThat(pod.get("kind").asString()).isEqualTo("pods");
    assertThat(pod.get("kindName").asString()).isEqualTo("Pod");
    assertThat(pod.get("namespace").asString()).isEqualTo("srch");

    JsonNode svc =
        hits(result)
            .filter(h -> "nginx-svc".equals(h.get("name").asString()))
            .findFirst()
            .orElseThrow();
    assertThat(svc.get("kind").asString()).isEqualTo("services");
    assertThat(svc.get("kindName").asString()).isEqualTo("Service");

    // Matching is case-insensitive.
    assertThat(names(search("q=NGIN"))).contains("nginx-a", "nginx-svc");
  }

  @Test
  void search_empty_or_blank_q_returns_empty_list() {
    assertThat(search(null)).as("no q param").isEmpty();
    assertThat(search("q=")).as("empty q").isEmpty();
    assertThat(search("q=%20%20")).as("blank q").isEmpty();
  }

  @Test
  void search_kinds_param_filters_registry_keys() {
    createPod("kflt-pod", "srch");
    admin
        .services()
        .inNamespace("srch")
        .resource(
            new ServiceBuilder()
                .withNewMetadata()
                .withName("kflt-svc")
                .withNamespace("srch")
                .endMetadata()
                .withNewSpec()
                .addNewPort()
                .withPort(80)
                .endPort()
                .endSpec()
                .build())
        .create();
    searchAwaiting("q=kflt", "kflt-pod", "kflt-svc");

    JsonNode podsOnly = search("q=kflt&kinds=pods");
    assertThat(names(podsOnly)).contains("kflt-pod").doesNotContain("kflt-svc");
    assertThat(hits(podsOnly).map(h -> h.get("kind").asString()).distinct().toList())
        .containsExactly("pods");

    JsonNode svcsOnly = search("q=kflt&kinds=services");
    assertThat(names(svcsOnly)).contains("kflt-svc").doesNotContain("kflt-pod");

    // Comma-separated multi-select covers both.
    assertThat(names(search("q=kflt&kinds=pods,services")))
        .contains("kflt-pod", "kflt-svc");

    // An unknown kinds token selects nothing rather than erroring.
    assertThat(search("q=kflt&kinds=bogus.example.com")).isEmpty();
  }

  @Test
  void search_limit_truncates_and_defaults_to_50() {
    for (int i = 0; i < 6; i++) {
      createConfigMap("lim-cm-" + i, "lim");
    }
    searchAwaiting("q=lim-cm", "lim-cm-0", "lim-cm-1", "lim-cm-2", "lim-cm-3", "lim-cm-4",
        "lim-cm-5");

    assertThat(search("q=lim-cm&limit=5").size()).as("limit=5 truncates").isEqualTo(5);
    assertThat(search("q=lim-cm").size())
        .as("all six under the default limit")
        .isEqualTo(6);
    assertThat(search("q=lim-cm&limit=1").size()).isEqualTo(1);
  }

  @Test
  void search_limit_clamps_at_100() {
    for (int i = 0; i < 105; i++) {
      createConfigMap("bulk-%03d".formatted(i), "bulk");
    }

    JsonNode[] result = new JsonNode[1];
    await(
        "all bulk configmaps cached",
        TIMEOUT,
        () -> {
          // Over-max limit: the response is bounded at 100 regardless of how
          // many cache entries match.
          result[0] = search("q=bulk&limit=500");
          return result[0].size() == 100;
        });
    assertThat(result[0].size()).isEqualTo(100);
    assertThat(hits(result[0]).map(h -> h.get("kind").asString()).distinct().toList())
        .containsExactly("configmaps");

    // And the same fixture proves the 50-hit default bound.
    assertThat(search("q=bulk").size()).isEqualTo(50);
  }

  @Test
  void search_dynamic_kind_reports_the_registry_key_spelling() {
    admin.apiextensions().v1().customResourceDefinitions().resource(widgetCrd()).create();
    await(
        "widgets.example.com claimed by the ctx session",
        TIMEOUT,
        () ->
            discovery.claims(
                ConnectionOwnerResolver.LOCAL, "ctx", "widgets.example.com"));
    ResourceDefinitionContext rdc =
        registry.resolve("widgets.example.com").orElseThrow().rdc();
    admin
        .genericKubernetesResources(rdc)
        .inNamespace("srch")
        .resource(widgetCr("ngx-widget", "srch"))
        .create();

    JsonNode result = searchAwaiting("q=ngx&kinds=widgets.example.com", "ngx-widget");

    assertThat(result.size()).isEqualTo(1);
    JsonNode hit = result.get(0);
    // The CRD spelling <plural>.<group> — the palette routes on it verbatim.
    assertThat(hit.get("kind").asString()).isEqualTo("widgets.example.com");
    assertThat(hit.get("kindName").asString()).isEqualTo("Widget");
    assertThat(hit.get("context").asString()).isEqualTo("ctx");
    assertThat(hit.get("namespace").asString()).isEqualTo("srch");
    assertThat(hit.get("name").asString()).isEqualTo("ngx-widget");
  }

  /**
   * The REQ-201.1 gate: after informer warm-up, repeated queries issue zero
   * API calls — every hit is served from the informer store.
   */
  @Test
  void search_serves_from_cache_without_api_fanout() {
    createPod("cache-probe", "fx");
    // First query demand-starts every kind's informer (one-time LIST+WATCH
    // each — the intended D1 warm-up, not per-request fan-out).
    searchAwaiting("q=cache-probe", "cache-probe");

    // Wait out the remaining one-time informer LISTs before snapshotting.
    await(
        "informer warm-up requests settled",
        TIMEOUT,
        () -> {
          long count = resourceApiCalls();
          sleep(400);
          return resourceApiCalls() == count;
        });
    long snapshot = resourceApiCalls();

    search("q=cache-probe");
    search("q=cache");
    search("q=zzzzz");
    search("q=cache&kinds=pods");
    search("q=cache-probe&kinds=pods,services&limit=10");
    sleep(250); // catch any async client calls the endpoint may have issued

    assertThat(resourceApiCalls())
        .as("no API fan-out: five further queries add zero API calls")
        .isEqualTo(snapshot);
  }

  @Test
  void search_unknown_context_returns_404() {
    ResponseEntity<JsonNode> response =
        rest.getForEntity(url("/api/clusters/nope/search?q=x"), JsonNode.class);
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
    assertThat(response.getBody()).isNotNull();
    assertThat(response.getBody().get("error").asString()).contains("nope");
  }
}
