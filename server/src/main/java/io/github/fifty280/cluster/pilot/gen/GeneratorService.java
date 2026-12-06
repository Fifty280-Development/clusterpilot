package io.github.fifty280.cluster.pilot.gen;

import io.github.fifty280.cluster.pilot.cluster.ClusterConnectionManager;
import io.github.fifty280.cluster.pilot.cluster.ClusterConnectionManager.UnknownConnectionException;
import io.github.fifty280.cluster.pilot.cluster.ClusterSession;
import io.github.fifty280.cluster.pilot.gen.dto.GeneratorResult;
import io.github.fifty280.cluster.pilot.resource.KindRegistry;
import io.github.fifty280.cluster.pilot.resource.KindRegistry.KindDef;
import io.github.fifty280.cluster.pilot.resource.ResourceService.UnknownKindException;
import io.fabric8.kubernetes.api.model.ConfigMapBuilder;
import io.fabric8.kubernetes.api.model.HasMetadata;
import io.fabric8.kubernetes.api.model.IntOrString;
import io.fabric8.kubernetes.api.model.Pod;
import io.fabric8.kubernetes.api.model.SecretBuilder;
import io.fabric8.kubernetes.api.model.ServiceBuilder;
import io.fabric8.kubernetes.api.model.apps.DaemonSet;
import io.fabric8.kubernetes.api.model.apps.Deployment;
import io.fabric8.kubernetes.api.model.apps.DeploymentBuilder;
import io.fabric8.kubernetes.api.model.apps.ReplicaSet;
import io.fabric8.kubernetes.api.model.apps.StatefulSet;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.KubernetesClientException;
import io.github.fifty280.cluster.pilot.json.KubeJson;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import org.springframework.stereotype.Service;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/**
 * REQ-910 — the kubectl generators.
 *
 * <p>{@code expose} builds a {@code v1 Service} fronting a workload: the
 * selector is the workload's pod labels — {@code spec.template.metadata.labels}
 * for deployments/statefulsets/daemonsets/replicasets, {@code metadata.labels}
 * for pods — matching {@code kubectl expose}'s choice of the pod-template
 * labels. The service name defaults to the target's; {@code targetPort}
 * defaults to {@code port}, {@code protocol} to TCP and {@code type} to
 * ClusterIP. Kinds outside that set answer 400; an existing service name a
 * 409 (pre-checked, and the API server's own 409 is also mapped).
 *
 * <p>{@code create} is the skeleton-manifest generator behind {@code
 * kubectl create}: {@code deployment} (requires {@code image}, optional
 * {@code replicas} — a single {@code app=<name>} container/selector),
 * {@code service} (requires {@code port}, optional {@code targetPort}),
 * {@code configmap} (requires a {@code data} map) and {@code secret}
 * (requires a {@code stringData} map). The manifest is created server-side;
 * unknown generator kinds and missing params are 400s, existing objects 409.
 *
 * <p>Protected/read-only enforcement is not done here —
 * {@code MutationPolicyInterceptor} guards every POST under {@code
 * /api/clusters/**} before a handler runs. API-server errors are wrapped in
 * {@link UpstreamException} carrying the server's status and message
 * verbatim; the controller mirrors 4xx and maps anything else to 502.
 */
@Service
public class GeneratorService {

  /** Workload kinds carrying pod labels a generated Service can select. */
  private static final Set<Class<? extends HasMetadata>> EXPOSABLE =
      Set.of(Deployment.class, StatefulSet.class, DaemonSet.class, ReplicaSet.class, Pod.class);

  /** Protocols a Service port accepts. */
  private static final Set<String> PROTOCOLS = Set.of("TCP", "UDP", "SCTP");

  /** Case-insensitive spellings → the canonical Service {@code spec.type}. */
  private static final Map<String, String> SERVICE_TYPES =
      Map.of(
          "clusterip", "ClusterIP",
          "nodeport", "NodePort",
          "loadbalancer", "LoadBalancer");

  /** Generator kinds {@code create} supports (singular spellings). */
  private static final Set<String> CREATE_KINDS =
      Set.of("deployment", "service", "configmap", "secret");

  /** Label key the generated skeletons stamp on selectors and templates. */
  private static final String APP_LABEL = "app";

  /** JSON for reading pod-template labels off arbitrary workload kinds. */
  private static final ObjectMapper JSON = KubeJson.MAPPER;

  private final ClusterConnectionManager connections;
  private final KindRegistry registry;

  public GeneratorService(ClusterConnectionManager connections, KindRegistry registry) {
    this.connections = connections;
    this.registry = registry;
  }

  /** The request cannot be fulfilled as asked (bad input) — 400. */
  public static class InvalidGeneratorRequestException extends RuntimeException {
    public InvalidGeneratorRequestException(String message) {
      super(message);
    }
  }

  /** The target workload does not exist — 404. */
  public static class GeneratorNotFoundException extends RuntimeException {
    public GeneratorNotFoundException(String message) {
      super(message);
    }
  }

  /** The generated object's name is already taken — 409. */
  public static class GeneratorConflictException extends RuntimeException {
    public GeneratorConflictException(String message) {
      super(message);
    }
  }

  /**
   * An upstream API-server failure, status and message preserved verbatim —
   * the controller mirrors 4xx onto the response, anything else → 502.
   */
  public static class UpstreamException extends RuntimeException {
    private final int status;

    public UpstreamException(int status, String message) {
      super(message);
      this.status = status;
    }

    public int status() {
      return status;
    }
  }

  /**
   * Creates a Service named {@code serviceName} (default: the target's name)
   * in the target's namespace selecting the workload's pod labels.
   */
  public GeneratorResult expose(
      String context,
      String kind,
      String namespace,
      String name,
      Integer port,
      Integer targetPort,
      String protocol,
      String type,
      String serviceName) {
    if (port == null) {
      throw new InvalidGeneratorRequestException("expose requires a body of {\"port\": n}");
    }
    checkPort(port, "port");
    if (targetPort != null) {
      checkPort(targetPort, "targetPort");
    }
    String proto = normalizeProtocol(protocol);
    String svcType = normalizeType(type);
    String svcName =
        serviceName == null || serviceName.isBlank() ? name : serviceName.trim();
    if (namespace == null || namespace.isBlank() || "-".equals(namespace)) {
      throw new InvalidGeneratorRequestException("expose requires a namespace");
    }

    KindDef def = registry.resolve(kind).orElseThrow(() -> new UnknownKindException(kind));
    if (!EXPOSABLE.contains(def.type())) {
      throw new InvalidGeneratorRequestException(
          "expose is not supported on kind '"
              + def.kind()
              + "' (deployments, statefulsets, daemonsets, replicasets and pods only)");
    }
    KubernetesClient client = client(context);
    try {
      HasMetadata workload =
          def.operation(client).inNamespace(namespace).withName(name).get();
      if (workload == null) {
        throw new GeneratorNotFoundException(def.kindName() + " " + name + " not found");
      }
      Map<String, String> selector = podLabels(workload);
      if (selector.isEmpty()) {
        throw new InvalidGeneratorRequestException(
            def.kindName() + " " + name + " has no pod labels to select");
      }
      if (client.services().inNamespace(namespace).withName(svcName).get() != null) {
        throw new GeneratorConflictException("service " + svcName + " already exists");
      }
      client
          .services()
          .inNamespace(namespace)
          .resource(
              new ServiceBuilder()
                  .withNewMetadata()
                  .withName(svcName)
                  .withNamespace(namespace)
                  .endMetadata()
                  .withNewSpec()
                  .withType(svcType)
                  .withSelector(selector)
                  .addNewPort()
                  .withPort(port)
                  .withTargetPort(new IntOrString(targetPort != null ? targetPort : port))
                  .withProtocol(proto)
                  .endPort()
                  .endSpec()
                  .build())
          .create();
      return new GeneratorResult(
          "Service",
          namespace,
          svcName,
          "service " + svcName + " exposed (" + def.kindName() + " " + name + ")");
    } catch (KubernetesClientException e) {
      throw upstream(e);
    }
  }

  /**
   * Generates and server-side creates a minimal manifest for {@code kind}
   * (deployment/service/configmap/secret, singular or plural,
   * case-insensitive) named {@code name} in {@code namespace}.
   */
  public GeneratorResult create(
      String context,
      String namespace,
      String kind,
      String name,
      Map<String, Object> params) {
    String gen = normalizeGeneratorKind(kind);
    if (name == null || name.isBlank()) {
      throw new InvalidGeneratorRequestException("create requires a non-blank name");
    }
    Map<String, Object> p = params != null ? params : Map.of();
    KubernetesClient client = client(context);
    try {
      return switch (gen) {
        case "deployment" -> createDeployment(client, namespace, name.trim(), p);
        case "service" -> createService(client, namespace, name.trim(), p);
        case "configmap" -> createConfigMap(client, namespace, name.trim(), p);
        case "secret" -> createSecret(client, namespace, name.trim(), p);
        default -> throw new IllegalStateException("unguarded generator kind: " + gen);
      };
    } catch (KubernetesClientException e) {
      throw upstream(e);
    }
  }

  // ------------------------------------------------------------------ create generators

  /**
   * {@code deployment}: requires {@code image}; optional {@code replicas}
   * (default 1). The skeleton uses {@code app=<name>} for the selector, the
   * pod-template labels and the single container name — the same shape
   * {@code kubectl create deployment} emits.
   */
  private GeneratorResult createDeployment(
      KubernetesClient client, String namespace, String name, Map<String, Object> params) {
    String image = requireString(params, "image", "deployment");
    int replicas = intParam(params, "replicas", 1);
    if (replicas < 0) {
      throw new InvalidGeneratorRequestException("param 'replicas' must be >= 0");
    }
    ensureAbsent(
        client.apps().deployments().inNamespace(namespace).withName(name).get() != null,
        "deployment",
        name);
    client
        .apps()
        .deployments()
        .inNamespace(namespace)
        .resource(
            new DeploymentBuilder()
                .withNewMetadata()
                .withName(name)
                .withNamespace(namespace)
                .endMetadata()
                .withNewSpec()
                .withReplicas(replicas)
                .withNewSelector()
                .addToMatchLabels(APP_LABEL, name)
                .endSelector()
                .withNewTemplate()
                .withNewMetadata()
                .addToLabels(APP_LABEL, name)
                .endMetadata()
                .withNewSpec()
                .addNewContainer()
                .withName(name)
                .withImage(image)
                .endContainer()
                .endSpec()
                .endTemplate()
                .endSpec()
                .build())
        .create();
    return new GeneratorResult(
        "Deployment", namespace, name, "deployment.apps/" + name + " created");
  }

  /** {@code service}: requires {@code port}; optional {@code targetPort}. */
  private GeneratorResult createService(
      KubernetesClient client, String namespace, String name, Map<String, Object> params) {
    int port = intParam(params, "port", null);
    checkPort(port, "port");
    Integer targetPort =
        params.containsKey("targetPort") ? intParam(params, "targetPort", null) : null;
    if (targetPort != null) {
      checkPort(targetPort, "targetPort");
    }
    ensureAbsent(
        client.services().inNamespace(namespace).withName(name).get() != null,
        "service",
        name);
    client
        .services()
        .inNamespace(namespace)
        .resource(
            new ServiceBuilder()
                .withNewMetadata()
                .withName(name)
                .withNamespace(namespace)
                .endMetadata()
                .withNewSpec()
                .withType("ClusterIP")
                .withSelector(Map.of(APP_LABEL, name))
                .addNewPort()
                .withPort(port)
                .withTargetPort(new IntOrString(targetPort != null ? targetPort : port))
                .withProtocol("TCP")
                .endPort()
                .endSpec()
                .build())
        .create();
    return new GeneratorResult("Service", namespace, name, "service/" + name + " created");
  }

  /** {@code configmap}: requires a {@code data} map (may be empty). */
  private GeneratorResult createConfigMap(
      KubernetesClient client, String namespace, String name, Map<String, Object> params) {
    Map<String, String> data = mapParam(params, "data", "configmap");
    ensureAbsent(
        client.configMaps().inNamespace(namespace).withName(name).get() != null,
        "configmap",
        name);
    client
        .configMaps()
        .inNamespace(namespace)
        .resource(
            new ConfigMapBuilder()
                .withNewMetadata()
                .withName(name)
                .withNamespace(namespace)
                .endMetadata()
                .withData(data)
                .build())
        .create();
    return new GeneratorResult(
        "ConfigMap", namespace, name, "configmap/" + name + " created");
  }

  /** {@code secret}: requires a {@code stringData} map (may be empty). */
  private GeneratorResult createSecret(
      KubernetesClient client, String namespace, String name, Map<String, Object> params) {
    Map<String, String> stringData = mapParam(params, "stringData", "secret");
    ensureAbsent(
        client.secrets().inNamespace(namespace).withName(name).get() != null,
        "secret",
        name);
    client
        .secrets()
        .inNamespace(namespace)
        .resource(
            new SecretBuilder()
                .withNewMetadata()
                .withName(name)
                .withNamespace(namespace)
                .endMetadata()
                .withStringData(stringData)
                .build())
        .create();
    return new GeneratorResult("Secret", namespace, name, "secret/" + name + " created");
  }

  // ------------------------------------------------------------------ internals

  private KubernetesClient client(String context) {
    ClusterSession session =
        connections
            .session(context)
            .orElseThrow(() -> new UnknownConnectionException(context));
    return session.client();
  }

  /**
   * The workload's pod labels: {@code spec.template.metadata.labels} for
   * template-carrying kinds, {@code metadata.labels} for pods — read off the
   * serialized form so one path serves every exposable kind.
   */
  private static Map<String, String> podLabels(HasMetadata workload) {
    JsonNode node = JSON.valueToTree(workload);
    JsonNode labels =
        workload instanceof Pod
            ? node.path("metadata").path("labels")
            : node.path("spec").path("template").path("metadata").path("labels");
    Map<String, String> selector = new LinkedHashMap<>();
    if (labels.isObject()) {
      labels
          .properties()
          .forEach(
              e -> {
                if (e.getValue().isString()) {
                  selector.put(e.getKey(), e.getValue().asString());
                }
              });
    }
    return selector;
  }

  /** The create-kind spelling normalized to its singular lowercase form. */
  private static String normalizeGeneratorKind(String kind) {
    if (kind == null || kind.isBlank()) {
      throw new InvalidGeneratorRequestException(
          "create requires a body of {\"kind\": \"…\", \"name\": \"…\", \"params\": {…}}");
    }
    String gen = kind.trim().toLowerCase(Locale.ROOT);
    if (!CREATE_KINDS.contains(gen) && gen.endsWith("s")) {
      gen = gen.substring(0, gen.length() - 1);
    }
    if (!CREATE_KINDS.contains(gen)) {
      throw new InvalidGeneratorRequestException(
          "unknown generator kind '"
              + kind
              + "' (expected deployment, service, configmap, or secret)");
    }
    return gen;
  }

  /** The service name is taken — fail before issuing the create. */
  private static void ensureAbsent(boolean exists, String kind, String name) {
    if (exists) {
      throw new GeneratorConflictException(kind + " " + name + " already exists");
    }
  }

  private static void checkPort(int port, String field) {
    if (port < 1 || port > 65535) {
      throw new InvalidGeneratorRequestException(
          field + " must be between 1 and 65535 (got " + port + ")");
    }
  }

  private static String normalizeProtocol(String protocol) {
    if (protocol == null || protocol.isBlank()) {
      return "TCP";
    }
    String proto = protocol.trim().toUpperCase(Locale.ROOT);
    if (!PROTOCOLS.contains(proto)) {
      throw new InvalidGeneratorRequestException(
          "unknown protocol '" + protocol + "' (expected TCP, UDP, or SCTP)");
    }
    return proto;
  }

  private static String normalizeType(String type) {
    if (type == null || type.isBlank()) {
      return "ClusterIP";
    }
    String normalized = SERVICE_TYPES.get(type.trim().toLowerCase(Locale.ROOT));
    if (normalized == null) {
      throw new InvalidGeneratorRequestException(
          "unknown service type '"
              + type
              + "' (expected ClusterIP, NodePort, or LoadBalancer)");
    }
    return normalized;
  }

  /** A required non-blank string param. */
  private static String requireString(
      Map<String, Object> params, String key, String generatorKind) {
    Object value = params.get(key);
    if (value == null) {
      throw new InvalidGeneratorRequestException(
          generatorKind + " generator requires params." + key);
    }
    if (!(value instanceof String s) || s.isBlank()) {
      throw new InvalidGeneratorRequestException(
          "param '" + key + "' must be a non-blank string");
    }
    return s.trim();
  }

  /**
   * An integer param — required when {@code defaultValue} is null. Accepts
   * JSON numbers and numeric strings.
   */
  private static int intParam(Map<String, Object> params, String key, Integer defaultValue) {
    Object value = params.get(key);
    if (value == null) {
      if (defaultValue == null) {
        throw new InvalidGeneratorRequestException("missing required param '" + key + "'");
      }
      return defaultValue;
    }
    if (value instanceof Number n) {
      return n.intValue();
    }
    if (value instanceof String s) {
      try {
        return Integer.parseInt(s.trim());
      } catch (NumberFormatException ignored) {
        // fall through to the 400 below
      }
    }
    throw new InvalidGeneratorRequestException("param '" + key + "' must be an integer");
  }

  /** A required map-of-strings param (configmap {@code data}, secret {@code stringData}). */
  private static Map<String, String> mapParam(
      Map<String, Object> params, String key, String generatorKind) {
    Object value = params.get(key);
    if (value == null) {
      throw new InvalidGeneratorRequestException(
          generatorKind + " generator requires params." + key + " (a map of string values)");
    }
    if (!(value instanceof Map<?, ?> map)) {
      throw new InvalidGeneratorRequestException("param '" + key + "' must be a map");
    }
    Map<String, String> out = new LinkedHashMap<>();
    for (Map.Entry<?, ?> entry : map.entrySet()) {
      if (entry.getKey() == null || entry.getValue() == null) {
        throw new InvalidGeneratorRequestException(
            "param '" + key + "' keys and values must be non-null strings");
      }
      if (!(entry.getValue() instanceof String
          || entry.getValue() instanceof Number
          || entry.getValue() instanceof Boolean)) {
        throw new InvalidGeneratorRequestException(
            "param '" + key + "' values must be scalars");
      }
      out.put(String.valueOf(entry.getKey()), String.valueOf(entry.getValue()));
    }
    return out;
  }

  /** 409 maps to a conflict; every other API-server error surfaces verbatim. */
  private static RuntimeException upstream(KubernetesClientException e) {
    if (e.getCode() == 409) {
      return new GeneratorConflictException(message(e));
    }
    return new UpstreamException(e.getCode(), message(e));
  }

  private static String message(KubernetesClientException e) {
    return e.getMessage() != null ? e.getMessage() : "cluster error";
  }
}
