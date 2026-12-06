package io.github.fifty280.cluster.pilot.metrics.prometheus;

import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.kubeconfigYaml;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.startMockServer;
import static org.assertj.core.api.Assertions.assertThat;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.shutdownQuietly;

import io.github.fifty280.cluster.pilot.cluster.ClusterConnectionManager;
import io.github.fifty280.cluster.pilot.cluster.ContextInfo;
import io.github.fifty280.cluster.pilot.cluster.CredentialSource;
import io.github.fifty280.cluster.pilot.metrics.prometheus.PrometheusEndpointResolver.Endpoint;
import io.github.fifty280.cluster.pilot.metrics.prometheus.PrometheusEndpointResolver.Resolution;
import com.sun.net.httpserver.HttpServer;
import io.fabric8.kubernetes.api.model.ServiceBuilder;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.server.mock.KubernetesMockServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import io.github.fifty280.cluster.pilot.LocalRestClient;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

/**
 * REQ-401.1 + REQ-401.2 — the Prometheus endpoint-resolution seam:
 * {@link PrometheusDiscovery} probes a bounded service-name/namespace set per
 * session and {@link PrometheusEndpointResolver} applies override &gt;
 * detected &gt; absent.
 *
 * <p>Clusters:
 * <ul>
 *   <li>{@code prom} — mock API server hosting {@code prometheus-server} in
 *       {@code monitoring} (port 9090). Contexts {@code ctx}, {@code over} and
 *       {@code bad} all connect to it.
 *   <li>{@code bare} — no Prometheus service at all: detection must report
 *       absent.
 *   <li>{@code late} — a Prometheus service installed mid-test: proves a
 *       negative probe is not latched and a positive one is cached.
 *   <li>{@code fakePrometheus} — a plain JDK {@link HttpServer} standing in
 *       for an external Prometheus: the {@code over} context's
 *       {@code clusterpilot.prometheus.urls.over} override. Its hit counter proves
 *       probe traffic goes to the override address, not the cluster.
 * </ul>
 */
@SpringBootTest(
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = "clusterpilot.prometheus.urls.bad=http://127.0.0.1:1/")
@ActiveProfiles("local")
class PrometheusEndpointIT {

  private static KubernetesMockServer prom;
  private static KubernetesMockServer bare;
  private static KubernetesMockServer late;

  /** Requests received by the fake external Prometheus (the {@code over} override). */
  private static final AtomicInteger fakeHits = new AtomicInteger();
  private static final HttpServer fakePrometheus = startFakePrometheus();

  private static HttpServer startFakePrometheus() {
    try {
      HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
      // Any HTTP response proves reachability — the resolver must accept it.
      server.createContext(
          "/",
          exchange -> {
            fakeHits.incrementAndGet();
            byte[] body = "Prometheus is Healthy".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
          });
      server.start();
      return server;
    } catch (IOException e) {
      throw new ExceptionInInitializerError(e);
    }
  }

  private static String fakePrometheusUrl() {
    return "http://127.0.0.1:" + fakePrometheus.getAddress().getPort();
  }

  @DynamicPropertySource
  static void prometheusOverride(DynamicPropertyRegistry registry) {
    registry.add("clusterpilot.prometheus.urls.over", PrometheusEndpointIT::fakePrometheusUrl);
  }

  @BeforeAll
  static void startClusters() {
    prom = startMockServer();
    bare = startMockServer();
    late = startMockServer();

    // In-cluster Prometheus at a well-known name: monitoring/prometheus-server:9090.
    prom.createClient()
        .services()
        .resource(
            new ServiceBuilder()
                .withNewMetadata()
                .withName("prometheus-server")
                .withNamespace("monitoring")
                .endMetadata()
                .withNewSpec()
                .addNewPort()
                .withName("http")
                .withPort(9090)
                .endPort()
                .endSpec()
                .build())
        .create();
  }

  @AfterAll
  static void stopClusters() {
    shutdownQuietly(prom);
    shutdownQuietly(late);
    shutdownQuietly(bare);
    fakePrometheus.stop(0);
  }

  @TestConfiguration
  static class TestBeans {

    @Bean
    @Primary
    CredentialSource stubCredentialSource() {
      return new CredentialSource() {
        @Override
        public List<ContextInfo> contexts() {
          return List.of(
              new ContextInfo("ctx", prom.url("/"), true),
              new ContextInfo("bare", bare.url("/"), false),
              new ContextInfo("late", late.url("/"), false),
              new ContextInfo("over", prom.url("/"), false),
              new ContextInfo("bad", prom.url("/"), false));
        }

        @Override
        public Optional<byte[]> kubeconfig(String contextName) {
          return switch (contextName) {
            case "ctx", "over", "bad" ->
                Optional.of(
                    kubeconfigYaml(contextName, prom.url("/")).getBytes(StandardCharsets.UTF_8));
            case "bare" ->
                Optional.of(
                    kubeconfigYaml("bare", bare.url("/")).getBytes(StandardCharsets.UTF_8));
            case "late" ->
                Optional.of(
                    kubeconfigYaml("late", late.url("/")).getBytes(StandardCharsets.UTF_8));
            default -> Optional.empty();
          };
        }
      };
    }
  }

  @LocalServerPort int port;
  @Autowired LocalRestClient rest;
  @Autowired PrometheusEndpointResolver resolver;
  @Autowired PrometheusProperties properties;
  @Autowired ClusterConnectionManager connections;

  private void connect(String context) {
    rest.postForEntity(
        url("/api/clusters/" + context + "/connect"), Map.of("protection", "OPEN"), String.class);
  }

  @AfterEach
  void tearDown() {
    for (String context : List.of("ctx", "bare", "late", "over", "bad")) {
      try {
        rest.postForEntity(url("/api/clusters/" + context + "/disconnect"), null, String.class);
      } catch (RuntimeException ignored) {
        // already disconnected
      }
    }
  }

  private String url(String path) {
    return "http://127.0.0.1:" + port + path;
  }

  private static Endpoint.InCluster assertInCluster(Resolution r) {
    assertThat(r).isInstanceOf(Resolution.Resolved.class);
    Endpoint ep = ((Resolution.Resolved) r).endpoint();
    assertThat(ep).isInstanceOf(Endpoint.InCluster.class);
    return (Endpoint.InCluster) ep;
  }

  // ------------------------------------------------------------------ tests

  /**
   * REQ-401.1: a connection to a cluster exposing a known Prometheus service
   * resolves a {@code {namespace, serviceName, port}} endpoint whose base URL
   * rides the API-server service-proxy — no credentials beyond the session
   * client's own auth headers ever leave it (REQ-404 boundary).
   */
  @Test
  void known_prometheus_service_resolves_incluster_proxy_endpoint() {
    connect("ctx");

    Endpoint.InCluster endpoint = assertInCluster(resolver.resolve("ctx"));
    assertThat(endpoint.service().namespace()).isEqualTo("monitoring");
    assertThat(endpoint.service().serviceName()).isEqualTo("prometheus-server");
    assertThat(endpoint.service().port()).isEqualTo(9090);

    KubernetesClient client =
        connections.session("ctx").orElseThrow().client();
    assertThat(endpoint.baseUrl(client))
        .isEqualTo(
            prom.url("/")
                + "api/v1/namespaces/monitoring/services/prometheus-server:9090/proxy");
  }

  /** REQ-401.1 gate: a cluster with no matching service reports absent. */
  @Test
  void no_matching_service_reports_absent() {
    connect("bare");

    Resolution first = resolver.resolve("bare");
    assertThat(first).isInstanceOf(Resolution.Absent.class);
    assertThat(((Resolution.Absent) first).reason()).isNotBlank();
    // A second call re-probes (the negative result is not cached) and still
    // reports absent — never an exception.
    assertThat(resolver.resolve("bare")).isInstanceOf(Resolution.Absent.class);
  }

  /**
   * REQ-401.1: a Prometheus installed after a failed probe is found on the
   * next call (negative results are never cached), while a positive result
   * stays cached for the session's lifetime (surviving service deletion).
   */
  @Test
  void negative_probe_reprobes_and_positive_result_is_cached() {
    connect("late");
    assertThat(resolver.resolve("late")).isInstanceOf(Resolution.Absent.class);

    // "Install" Prometheus: prometheus in monitoring appears after the failed probe.
    KubernetesClient lateAdmin = late.createClient();
    lateAdmin
        .services()
        .inNamespace("monitoring")
        .resource(
            new ServiceBuilder()
                .withNewMetadata()
                .withName("prometheus")
                .withNamespace("monitoring")
                .endMetadata()
                .withNewSpec()
                .addNewPort()
                .withName("web")
                .withPort(9090)
                .endPort()
                .endSpec()
                .build())
        .create();

    Endpoint.InCluster endpoint = assertInCluster(resolver.resolve("late"));
    assertThat(endpoint.service().serviceName()).isEqualTo("prometheus");
    assertThat(endpoint.service().port()).isEqualTo(9090);

    // Positive result cached: deleting the service cannot be observed.
    lateAdmin.services().inNamespace("monitoring").withName("prometheus").delete();
    assertThat(resolver.resolve("late"))
        .as("a resolved endpoint stays cached for the session")
        .isInstanceOf(Resolution.Resolved.class);
    lateAdmin.close();
  }

  /**
   * REQ-401.2: {@code clusterpilot.prometheus.urls.over} wins over auto-detection
   * on a cluster that does expose a Prometheus service — and the reachability
   * probe provably hits the override address, not the cluster.
   */
  @Test
  void configured_override_wins_over_autodetection() {
    connect("over");

    Resolution r = resolver.resolve("over");
    assertThat(r).isInstanceOf(Resolution.Resolved.class);
    Endpoint ep = ((Resolution.Resolved) r).endpoint();
    assertThat(ep).isInstanceOf(Endpoint.External.class);
    assertThat(((Endpoint.External) ep).url().toString()).isEqualTo(fakePrometheusUrl());

    assertThat(fakeHits.get())
        .as("the override address is what gets probed — not the cluster")
        .isGreaterThanOrEqualTo(1);
    assertThat(properties.urlFor("over")).contains(fakePrometheusUrl());
  }

  /**
   * REQ-401.2 Fail leg: a configured-but-unreachable override is an explicit
   * unreachable result — never a silent fallback to the auto-detected service
   * (which exists on the {@code bad} context's cluster).
   */
  @Test
  void unreachable_override_is_explicit_never_silent_fallback() {
    connect("bad");

    Resolution r = resolver.resolve("bad");
    assertThat(r).isInstanceOf(Resolution.OverrideUnreachable.class);
    Resolution.OverrideUnreachable unreachable = (Resolution.OverrideUnreachable) r;
    assertThat(unreachable.url().toString()).startsWith("http://127.0.0.1:1");
    assertThat(unreachable.reason()).isNotBlank();
  }
}
