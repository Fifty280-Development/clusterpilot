package io.github.fifty280.cluster.pilot.action;

import io.github.fifty280.cluster.pilot.action.dto.ActionResult;
import io.github.fifty280.cluster.pilot.cluster.ClusterConnectionManager;
import io.github.fifty280.cluster.pilot.cluster.ClusterConnectionManager.UnknownConnectionException;
import io.github.fifty280.cluster.pilot.cluster.ClusterSession;
import io.github.fifty280.cluster.pilot.resource.KindRegistry;
import io.github.fifty280.cluster.pilot.resource.KindRegistry.KindDef;
import io.github.fifty280.cluster.pilot.resource.ResourceService.UnknownKindException;
import io.fabric8.kubernetes.api.model.DeletionPropagation;
import io.fabric8.kubernetes.api.model.HasMetadata;
import io.fabric8.kubernetes.api.model.KubernetesResourceList;
import io.fabric8.kubernetes.api.model.apps.DaemonSet;
import io.fabric8.kubernetes.api.model.apps.Deployment;
import io.fabric8.kubernetes.api.model.apps.ReplicaSet;
import io.fabric8.kubernetes.api.model.apps.StatefulSet;
import io.fabric8.kubernetes.api.model.autoscaling.v2.HorizontalPodAutoscalerBuilder;
import io.fabric8.kubernetes.client.KubernetesClientException;
import io.fabric8.kubernetes.client.dsl.MixedOperation;
import io.fabric8.kubernetes.client.dsl.Resource;
import io.fabric8.kubernetes.client.dsl.base.PatchContext;
import io.fabric8.kubernetes.client.dsl.base.PatchType;
import io.fabric8.kubernetes.client.extension.ExtensibleResource;
import io.github.fifty280.cluster.pilot.json.KubeJson;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.springframework.stereotype.Service;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/**
 * REQ-010.1 — server-side mutating quick actions (ConOps §5 {@code
 * ActionService}): scale (merge-patch {@code spec.replicas}), rollout restart
 * (merge-patch the {@code kubectl.kubernetes.io/restartedAt} pod-template
 * annotation), and delete honoring the requested propagation policy
 * (Foreground/Background/Orphan).
 *
 * <p>REQ-905 — the kubectl imperative helpers: {@code label} and {@code
 * annotate} (JSON merge-patch {@code metadata.labels}/{@code
 * metadata.annotations}; a {@code null} value removes the key), {@code set
 * image} (a JSON patch {@code replace} on the pod-template container image —
 * precise to the named container so siblings are untouched), {@code
 * autoscale} (creates an {@code autoscaling/v2} HPA targeting the object —
 * the API server's 409 on a name clash is mirrored), and {@code wait} (polls
 * the object until a {@code status.conditions} entry turns {@code True},
 * timing out at the caller's deadline capped at {@value #MAX_WAIT_SECONDS}s).
 *
 * <p>Which kinds support which action is declared as data — the scale set is
 * the registered workload kinds carrying {@code spec.replicas}; the restart
 * set is those carrying a pod template. Delete is valid on every registered
 * kind. All kinds resolve through {@link KindRegistry} (plural, singular, or
 * API kind name, case-insensitive), the same convention as the table/YAML
 * endpoints.
 *
 * <p>Protected/read-only enforcement is <em>not</em> done here —
 * {@code MutationPolicyInterceptor} guards every mutating verb under {@code
 * /api/clusters/**} before a handler runs. API-server errors (RBAC 403, not
 * found, …) are caught and returned as {@link ActionResult} errors carrying
 * the server's status and message verbatim.
 */
@Service
public class ActionService {

  /** kubectl-style restart marker, set on {@code spec.template.metadata}. */
  static final String RESTART_ANNOTATION = "kubectl.kubernetes.io/restartedAt";

  /** Path-segment placeholder for "no namespace" (cluster-scoped kinds). */
  static final String CLUSTER_SCOPE = "-";

  /** Registered workload kinds exposing {@code spec.replicas}. */
  private static final Set<Class<? extends HasMetadata>> SCALABLE =
      Set.of(Deployment.class, StatefulSet.class, ReplicaSet.class);

  /** Registered workload kinds exposing a pod template to stamp. */
  private static final Set<Class<? extends HasMetadata>> RESTARTABLE =
      Set.of(Deployment.class, StatefulSet.class, DaemonSet.class);

  /** Registered kinds kubectl {@code set image} targets — pod-template workloads. */
  private static final Set<Class<? extends HasMetadata>> SET_IMAGEABLE =
      Set.of(Deployment.class, StatefulSet.class, DaemonSet.class);

  /** kubectl-style {@code --for} prefix the wait action accepts. */
  private static final String CONDITION_PREFIX = "condition=";

  /** kubectl's default {@code --timeout} for {@code wait}: 30 seconds. */
  private static final Duration DEFAULT_WAIT_TIMEOUT = Duration.ofSeconds(30);

  /** Server-side ceiling for {@code wait}: 600 seconds, per REQ-905.5. */
  private static final long MAX_WAIT_SECONDS = 600;
  private static final Duration MAX_WAIT_TIMEOUT = Duration.ofSeconds(MAX_WAIT_SECONDS);

  /** Poll cadence for {@code wait}. */
  private static final Duration WAIT_POLL_INTERVAL = Duration.ofMillis(200);

  /** One Go-style duration segment, e.g. {@code 1m} / {@code 30s} / {@code 500ms}. */
  private static final Pattern DURATION_SEGMENT =
      // Possessive quantifiers — the value is API-supplied, and a
      // backtracking number group is a ReDoS surface on long digit runs.
      Pattern.compile("(\\d++(?:\\.\\d++)?)(ns|us|µs|ms|s|m|h)");

  /** JSON for patch bodies and for reading conditions off arbitrary kinds. */
  private static final ObjectMapper JSON = KubeJson.MAPPER;

  private final ClusterConnectionManager connections;
  private final KindRegistry registry;

  public ActionService(ClusterConnectionManager connections, KindRegistry registry) {
    this.connections = connections;
    this.registry = registry;
  }

  /** The request cannot be fulfilled as asked (bad input) — 400. */
  public static class InvalidActionException extends RuntimeException {
    public InvalidActionException(String message) {
      super(message);
    }
  }

  /** The kind does not support the requested action — 400. */
  public static class ActionNotSupportedException extends RuntimeException {
    public ActionNotSupportedException(String action, String kind) {
      super("action '" + action + "' is not supported on kind '" + kind + "'");
    }
  }

  /**
   * Merge-patches {@code spec.replicas} to {@code replicas} on a scalable
   * workload kind (deployments, statefulsets, replicasets).
   */
  public ActionResult scale(
      String context, String kind, String namespace, String name, int replicas) {
    if (replicas < 0) {
      throw new InvalidActionException("replicas must be >= 0");
    }
    Target target = target(context, kind, namespace, name, "scale", SCALABLE);
    String patch = "{\"spec\":{\"replicas\":" + replicas + "}}";
    try {
      target.resource().patch(PatchContext.of(PatchType.JSON_MERGE), patch);
      return ActionResult.success(
          "scale",
          target.def().kind(),
          target.namespace(),
          name,
          "scaled " + target.def().kindName() + " " + name + " to " + replicas);
    } catch (KubernetesClientException e) {
      return ActionResult.error(
          "scale",
          target.def().kind(),
          target.namespace(),
          name,
          e.getCode(),
          message(e));
    }
  }

  /**
   * Merge-patches {@code spec.template.metadata.annotations[
   * kubectl.kubernetes.io/restartedAt]} to the current timestamp on a
   * restartable workload kind (deployments, statefulsets, daemonsets) — the
   * kubectl rollout-restart mechanism.
   */
  public ActionResult restart(String context, String kind, String namespace, String name) {
    Target target = target(context, kind, namespace, name, "restart", RESTARTABLE);
    String patch =
        "{\"spec\":{\"template\":{\"metadata\":{\"annotations\":{\""
            + RESTART_ANNOTATION
            + "\":\""
            + Instant.now()
            + "\"}}}}}";
    try {
      target.resource().patch(PatchContext.of(PatchType.JSON_MERGE), patch);
      return ActionResult.success(
          "restart",
          target.def().kind(),
          target.namespace(),
          name,
          "restarted " + target.def().kindName() + " " + name);
    } catch (KubernetesClientException e) {
      return ActionResult.error(
          "restart",
          target.def().kind(),
          target.namespace(),
          name,
          e.getCode(),
          message(e));
    }
  }

  /**
   * Deletes the object honoring {@code propagationPolicy}
   * (Foreground/Background/Orphan, case-insensitive; default Background) —
   * valid on every registered kind.
   */
  public ActionResult delete(
      String context, String kind, String namespace, String name, String propagationPolicy) {
    DeletionPropagation propagation = propagation(propagationPolicy);
    Target target = target(context, kind, namespace, name, "delete", null);
    try {
      Resource<? extends HasMetadata> resource = target.resource();
      if (!(resource instanceof ExtensibleResource<?> extensible)) {
        // All client.operations-backed resources are extensible; this is a
        // defensive branch, not a reachable path through client.resources().
        return ActionResult.error(
            "delete",
            target.def().kind(),
            target.namespace(),
            name,
            500,
            "resource handle does not support delete options");
      }
      extensible.withPropagationPolicy(propagation).delete();
      return ActionResult.success(
          "delete",
          target.def().kind(),
          target.namespace(),
          name,
          "deleted " + target.def().kindName() + " " + name);
    } catch (KubernetesClientException e) {
      return ActionResult.error(
          "delete",
          target.def().kind(),
          target.namespace(),
          name,
          e.getCode(),
          message(e));
    }
  }

  /**
   * REQ-905.1 — merge-patches {@code metadata.labels} on any registered
   * kind; a {@code null} entry value removes that key (RFC 7386).
   */
  public ActionResult patchLabels(
      String context, String kind, String namespace, String name, Map<String, String> labels) {
    return mergePatchMetadata(context, kind, namespace, name, "labels", labels);
  }

  /**
   * REQ-905.2 — merge-patches {@code metadata.annotations} on any
   * registered kind; a {@code null} entry value removes that key.
   */
  public ActionResult patchAnnotations(
      String context,
      String kind,
      String namespace,
      String name,
      Map<String, String> annotations) {
    return mergePatchMetadata(context, kind, namespace, name, "annotations", annotations);
  }

  /**
   * REQ-905.3 — sets the image of the named pod-template container on a
   * deployment/daemonset/statefulset. Reads the object to locate the
   * container ({@code spec.template.spec.containers}, then {@code
   * initContainers}, matching kubectl's search) and issues a JSON patch
   * {@code replace} on that one element — an array-indexed operation that
   * leaves sibling containers and their other fields untouched.
   */
  public ActionResult setImage(
      String context,
      String kind,
      String namespace,
      String name,
      String container,
      String image) {
    if (container == null || container.isBlank()) {
      throw new InvalidActionException("set-image requires a container name");
    }
    if (image == null || image.isBlank()) {
      throw new InvalidActionException("set-image requires an image");
    }
    Target target = target(context, kind, namespace, name, "set-image", SET_IMAGEABLE);
    try {
      HasMetadata current = target.resource().get();
      if (current == null) {
        return notFound("set-image", target, name);
      }
      String path = containerImagePath(JSON.valueToTree(current), container);
      if (path == null) {
        throw new InvalidActionException(
            "no container named '" + container + "' in the pod template of " + name);
      }
      String patch;
      try {
        patch =
            JSON.writeValueAsString(
                List.of(Map.of("op", "replace", "path", path, "value", image)));
      } catch (JacksonException e) {
        throw new IllegalStateException("could not encode the image patch", e);
      }
      target.resource().patch(PatchContext.of(PatchType.JSON), patch);
      return ActionResult.success(
          "set-image",
          target.def().kind(),
          target.namespace(),
          name,
          "image of container '" + container + "' on " + target.def().kindName() + " "
              + name + " set to " + image);
    } catch (KubernetesClientException e) {
      return ActionResult.error(
          "set-image",
          target.def().kind(),
          target.namespace(),
          name,
          e.getCode(),
          message(e));
    }
  }

  /**
   * REQ-905.4 — creates an {@code autoscaling/v2} HorizontalPodAutoscaler
   * named after and targeting a scalable object (deployment/statefulset/
   * replicaset). {@code min} may be omitted (the API server defaults it to
   * 1); {@code cpuPercent} adds the CPU-utilization metric kubectl {@code
   * --cpu-percent} produces. A name clash surfaces the server's 409.
   */
  public ActionResult autoscale(
      String context,
      String kind,
      String namespace,
      String name,
      Integer min,
      Integer max,
      Integer cpuPercent) {
    if (max == null) {
      throw new InvalidActionException("autoscale requires a body of {\"min\": n, \"max\": n}");
    }
    if (min != null && min < 1) {
      throw new InvalidActionException("min replicas must be >= 1");
    }
    if (max < 1) {
      throw new InvalidActionException("max replicas must be >= 1");
    }
    if (min != null && min > max) {
      throw new InvalidActionException("min replicas must be <= max replicas");
    }
    if (cpuPercent != null && cpuPercent < 1) {
      throw new InvalidActionException("cpuPercent must be >= 1");
    }
    Target target = target(context, kind, namespace, name, "autoscale", SCALABLE);
    try {
      HorizontalPodAutoscalerBuilder builder =
          new HorizontalPodAutoscalerBuilder()
              .withNewMetadata()
              .withName(name)
              .withNamespace(target.namespace())
              .endMetadata()
              .withNewSpec()
              .withMinReplicas(min)
              .withMaxReplicas(max)
              .withNewScaleTargetRef()
              .withApiVersion(HasMetadata.getApiVersion(target.def().type()))
              .withKind(target.def().kindName())
              .withName(name)
              .endScaleTargetRef()
              .endSpec();
      if (cpuPercent != null) {
        builder
            .editSpec()
            .addNewMetric()
            .withType("Resource")
            .withNewResource()
            .withName("cpu")
            .withNewTarget()
            .withType("Utilization")
            .withAverageUtilization(cpuPercent)
            .endTarget()
            .endResource()
            .endMetric()
            .endSpec();
      }
      target
          .session()
          .client()
          .autoscaling()
          .v2()
          .horizontalPodAutoscalers()
          .inNamespace(target.namespace())
          .resource(builder.build())
          .create();
      return ActionResult.success(
          "autoscale",
          target.def().kind(),
          target.namespace(),
          name,
          "autoscaled " + target.def().kindName() + " " + name + " (min "
              + (min == null ? "default" : min) + ", max " + max + ")");
    } catch (KubernetesClientException e) {
      return ActionResult.error(
          "autoscale",
          target.def().kind(),
          target.namespace(),
          name,
          e.getCode(),
          message(e));
    }
  }

  /**
   * REQ-905.5 — polls the object until a {@code status.conditions} entry
   * matching {@code forSpec} ({@code condition=<type>}) reports {@code
   * status: "True"} or the timeout expires. Mirrors {@code kubectl wait
   * --for=condition=Ready --timeout=30s}: the timeout is a Go-style
   * duration (default 30s) clamped to {@value #MAX_WAIT_SECONDS}s; a
   * deadline expiry yields a 504 result.
   */
  public ActionResult waitForCondition(
      String context, String kind, String namespace, String name, String forSpec, String timeout) {
    String condition = parseCondition(forSpec);
    Duration deadline = parseTimeout(timeout);
    Target target = target(context, kind, namespace, name, "wait", null);
    long stop = System.nanoTime() + deadline.toNanos();
    try {
      while (true) {
        HasMetadata current = target.resource().get();
        if (current == null) {
          return notFound("wait", target, name);
        }
        if (conditionMet(JSON.valueToTree(current), condition)) {
          return ActionResult.success(
              "wait",
              target.def().kind(),
              target.namespace(),
              name,
              "condition " + condition + " met for " + target.def().kindName() + " " + name);
        }
        if (System.nanoTime() >= stop) {
          return ActionResult.error(
              "wait",
              target.def().kind(),
              target.namespace(),
              name,
              504,
              "timed out waiting for condition " + condition + " on "
                  + target.def().kindName() + " " + name);
        }
        try {
          Thread.sleep(WAIT_POLL_INTERVAL);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          return ActionResult.error(
              "wait",
              target.def().kind(),
              target.namespace(),
              name,
              500,
              "interrupted waiting for condition " + condition);
        }
      }
    } catch (KubernetesClientException e) {
      return ActionResult.error(
          "wait",
          target.def().kind(),
          target.namespace(),
          name,
          e.getCode(),
          message(e));
    }
  }

  // ------------------------------------------------------------------ internals

  /**
   * The shared body of {@link #patchLabels}/{@link #patchAnnotations}: a
   * JSON merge patch {@code {"metadata":{<field>:{k:v|null}}}} — {@code
   * null} values are serialized so the API server drops those keys.
   */
  private ActionResult mergePatchMetadata(
      String context,
      String kind,
      String namespace,
      String name,
      String field,
      Map<String, String> values) {
    Target target = target(context, kind, namespace, name, field, null);
    try {
      String patch;
      try {
        patch = JSON.writeValueAsString(Map.of("metadata", Map.of(field, values)));
      } catch (JacksonException e) {
        throw new IllegalStateException("could not encode the metadata patch", e);
      }
      target.resource().patch(PatchContext.of(PatchType.JSON_MERGE), patch);
      return ActionResult.success(
          field,
          target.def().kind(),
          target.namespace(),
          name,
          target.def().kindName() + " " + name + " " + field + " updated");
    } catch (KubernetesClientException e) {
      return ActionResult.error(
          field,
          target.def().kind(),
          target.namespace(),
          name,
          e.getCode(),
          message(e));
    }
  }

  /** A 404 result — {@code get()} returning null where the API server answered NotFound. */
  private static ActionResult notFound(String action, Target target, String name) {
    return ActionResult.error(
        action,
        target.def().kind(),
        target.namespace(),
        name,
        404,
        target.def().kindName() + " " + name + " not found");
  }

  /**
   * The JSON pointer to the {@code image} field of the pod-template
   * container named {@code container} — {@code
   * /spec/template/spec/containers/i/image} or the {@code initContainers}
   * equivalent; {@code null} when no such container exists.
   */
  private static String containerImagePath(JsonNode resource, String container) {
    JsonNode spec = resource.path("spec").path("template").path("spec");
    String found = containerImagePath(spec, "containers", container);
    return found != null ? found : containerImagePath(spec, "initContainers", container);
  }

  private static String containerImagePath(JsonNode podSpec, String field, String container) {
    JsonNode containers = podSpec.path(field);
    if (!containers.isArray()) {
      return null;
    }
    for (int i = 0; i < containers.size(); i++) {
      if (container.equals(containers.get(i).path("name").asString())) {
        return "/spec/template/spec/" + field + "/" + i + "/image";
      }
    }
    return null;
  }

  /** Whether any {@code status.conditions} entry of {@code type} is True. */
  private static boolean conditionMet(JsonNode resource, String type) {
    JsonNode conditions = resource.path("status").path("conditions");
    if (!conditions.isArray()) {
      return false;
    }
    for (JsonNode condition : conditions) {
      if (type.equals(condition.path("type").asString())
          && "true".equalsIgnoreCase(condition.path("status").asString())) {
        return true;
      }
    }
    return false;
  }

  /** The {@code wait} {@code for} spec: only {@code condition=<type>} is supported. */
  private static String parseCondition(String forSpec) {
    if (forSpec == null || forSpec.isBlank()) {
      throw new InvalidActionException("wait requires ?for=condition=<type>");
    }
    String spec = forSpec.trim();
    if (!spec.startsWith(CONDITION_PREFIX)) {
      throw new InvalidActionException(
          "unsupported wait --for '" + spec + "' (only condition=<type> is supported)");
    }
    String condition = spec.substring(CONDITION_PREFIX.length());
    if (condition.isBlank()) {
      throw new InvalidActionException("wait requires ?for=condition=<type>");
    }
    return condition;
  }

  /**
   * A Go-style duration ({@code 30s}, {@code 1m30s}, {@code 500ms}) for
   * {@code wait --timeout}; blank means kubectl's default. The result is
   * clamped to {@value #MAX_WAIT_SECONDS}s.
   */
  private static Duration parseTimeout(String raw) {
    if (raw == null || raw.isBlank()) {
      return DEFAULT_WAIT_TIMEOUT;
    }
    if (raw.trim().length() > 64) {
      throw new InvalidActionException("invalid timeout '" + raw + "'");
    }
    Matcher matcher = DURATION_SEGMENT.matcher(raw.trim());
    int pos = 0;
    long nanos = 0;
    while (matcher.find()) {
      if (matcher.start() != pos) {
        throw new InvalidActionException("invalid timeout '" + raw + "'");
      }
      double amount = Double.parseDouble(matcher.group(1));
      nanos += (long) (amount * unitNanos(matcher.group(2)));
      pos = matcher.end();
    }
    if (pos != raw.trim().length() || pos == 0) {
      throw new InvalidActionException("invalid timeout '" + raw + "'");
    }
    Duration duration = Duration.ofNanos(nanos);
    return duration.compareTo(MAX_WAIT_TIMEOUT) > 0 ? MAX_WAIT_TIMEOUT : duration;
  }

  private static long unitNanos(String unit) {
    return switch (unit) {
      case "h" -> Duration.ofHours(1).toNanos();
      case "m" -> Duration.ofMinutes(1).toNanos();
      case "s" -> Duration.ofSeconds(1).toNanos();
      case "ms" -> Duration.ofMillis(1).toNanos();
      case "us", "µs" -> 1_000L;
      default -> 1L; // ns
    };
  }

  /**
   * A resolved action target: kind definition, normalized namespace, resource
   * handle, and the owning session (for cross-resource writes like the HPA
   * {@code autoscale} creates).
   */
  private record Target(
      KindDef def,
      String namespace,
      Resource<? extends HasMetadata> resource,
      ClusterSession session) {}

  /**
   * Resolves kind through {@link KindRegistry}, the session through {@link
   * ClusterConnectionManager}, checks action applicability, and returns a
   * live resource handle. {@code supported == null} means "any kind"
   * (delete).
   */
  private Target target(
      String context,
      String kind,
      String namespace,
      String name,
      String action,
      Set<Class<? extends HasMetadata>> supported) {
    KindDef def = registry.resolve(kind).orElseThrow(() -> new UnknownKindException(kind));
    if (supported != null && !supported.contains(def.type())) {
      throw new ActionNotSupportedException(action, def.kind());
    }
    ClusterSession session =
        connections
            .session(context)
            .orElseThrow(() -> new UnknownConnectionException(context));
    String ns = normalizeNamespace(namespace);
    // def-aware routing (REQ-104.3): dynamic kinds bind the operation through
    // their RDC — client.resources(GenericKubernetesResource.class) has no
    // group/version/plural to address.
    MixedOperation<
            ? extends HasMetadata,
            ? extends KubernetesResourceList<? extends HasMetadata>,
            ? extends Resource<? extends HasMetadata>>
        op = def.operation(session.client());
    if (def.namespaced()) {
      if (ns == null) {
        throw new InvalidActionException("namespace is required for kind '" + def.kind() + "'");
      }
      return new Target(def, ns, op.inNamespace(ns).withName(name), session);
    }
    return new Target(def, null, op.withName(name), session);
  }

  /** The route's {@code {ns}} segment: {@code -} marks a cluster-scoped target. */
  private static String normalizeNamespace(String ns) {
    if (ns == null || ns.isBlank() || CLUSTER_SCOPE.equals(ns)) {
      return null;
    }
    return ns;
  }

  /** kubectl-style policy names, case-insensitive; null/blank → Background (API-server default). */
  private static DeletionPropagation propagation(String policy) {
    if (policy == null || policy.isBlank()) {
      return DeletionPropagation.BACKGROUND;
    }
    return switch (policy.toLowerCase(Locale.ROOT)) {
      case "foreground" -> DeletionPropagation.FOREGROUND;
      case "background" -> DeletionPropagation.BACKGROUND;
      case "orphan" -> DeletionPropagation.ORPHAN;
      default ->
          throw new InvalidActionException(
              "unknown propagation policy '"
                  + policy
                  + "' (expected Foreground, Background, or Orphan)");
    };
  }

  private static String message(KubernetesClientException e) {
    return e.getMessage() != null ? e.getMessage() : "cluster error";
  }
}
