package io.github.fifty280.cluster.pilot.detail;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.github.fifty280.cluster.pilot.cluster.ClusterConnectionManager;
import io.github.fifty280.cluster.pilot.cluster.ClusterConnectionManager.UnknownConnectionException;
import io.github.fifty280.cluster.pilot.cluster.ClusterSession;
import io.github.fifty280.cluster.pilot.detail.dto.ResourceDetail;
import io.github.fifty280.cluster.pilot.detail.dto.ResourceDetail.Condition;
import io.github.fifty280.cluster.pilot.detail.dto.ResourceDetail.EventEntry;
import io.github.fifty280.cluster.pilot.detail.dto.ResourceDetail.Field;
import io.github.fifty280.cluster.pilot.detail.dto.ResourceDetail.Metadata;
import io.github.fifty280.cluster.pilot.detail.dto.ResourceDetail.OwnerRef;
import io.github.fifty280.cluster.pilot.json.KubeJson;
import io.github.fifty280.cluster.pilot.resource.KindRegistry;
import io.github.fifty280.cluster.pilot.resource.KindRegistry.KindDef;
import io.github.fifty280.cluster.pilot.resource.ResourceService.UnknownKindException;
import io.github.fifty280.cluster.pilot.resource.dto.TableModel.ColumnDef;
import io.github.fifty280.cluster.pilot.resource.dto.TableModel.Row;
import io.fabric8.kubernetes.api.model.Event;
import io.fabric8.kubernetes.api.model.HasMetadata;
import io.fabric8.kubernetes.api.model.ObjectMeta;
import io.fabric8.kubernetes.api.model.ObjectReference;
import io.fabric8.kubernetes.client.informers.SharedIndexInformer;
import java.time.Duration;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.dataformat.yaml.YAMLFactory;
import tools.jackson.dataformat.yaml.YAMLMapper;
import tools.jackson.dataformat.yaml.YAMLWriteFeature;

/**
 * REQ-007.1 — the resource detail DTO served from the informer cache: the
 * registry's labeled overview fields, the cached object serialized to YAML,
 * the events whose {@code involvedObject} addresses the object, and the
 * kind's declared tab list.
 *
 * <p>No API calls per request: the object comes from the kind's informer
 * store (started on demand like {@code ResourceService}) and events from the
 * shared {@code events} informer. YAML serialization uses a direct mapper —
 * the same configuration {@code YamlService} uses for its live GET — so the
 * detail view never re-fetches the document over the wire.
 */
@Service
public class ResourceDetailService {

  private static final Logger log = LoggerFactory.getLogger(ResourceDetailService.class);

  /** Max wait for an informer's initial list before answering with what we have. */
  private static final Duration SYNC_WAIT = Duration.ofSeconds(10);

  /**
   * Kubernetes-shaped JSON — fabric8 8.x model types carry jackson-3-only
   * serializers, so generic reads go through {@link KubeJson#MAPPER}.
   */
  private static final ObjectMapper JSON = KubeJson.MAPPER;

  private static final List<String> PODS_TAB = List.of("pods");

  /**
   * Declared kind-specific tab ids (REQ-007.1). The base Overview/YAML/Events
   * tabs are implicit — these are the extra tabs the UI resolves through its
   * {@code detail-tabs} registry. Server and UI declarations share the same
   * ids (the UI degrades unknown ids to labeled placeholders).
   */
  private static final Map<String, List<String>> KIND_TABS =
      Map.of(
          "pods", List.of("logs", "metrics"),
          "nodes", List.of("metrics"),
          "deployments", PODS_TAB,
          "replicasets", PODS_TAB,
          "statefulsets", PODS_TAB,
          "daemonsets", PODS_TAB,
          "jobs", PODS_TAB,
          "cronjobs", List.of("jobs"),
          "services", List.of("endpoints"));

  private final ClusterConnectionManager connections;
  private final KindRegistry registry;

  /** YAML writer — plain block style, no {@code ---} marker, no null fields. */
  private final YAMLMapper yaml;

  public ResourceDetailService(ClusterConnectionManager connections, KindRegistry registry) {
    this.connections = connections;
    this.registry = registry;
    this.yaml =
        YAMLMapper.builder(new YAMLFactory())
            .disable(YAMLWriteFeature.WRITE_DOC_START_MARKER)
            .changeDefaultPropertyInclusion(
                v -> v.withValueInclusion(JsonInclude.Include.NON_NULL))
            .build();
  }

  /**
   * The detail DTO for ({@code context}, {@code kind}, {@code namespace},
   * {@code name}). {@code namespace} is matched for namespaced kinds and
   * ignored for cluster-scoped ones (the route always carries a segment,
   * e.g. the UI's {@code _all} sentinel).
   *
   * @throws UnknownKindException the kind is not in the registry
   * @throws UnknownConnectionException no managed connection for the context
   * @throws ObjectNotFoundException no cached object matches
   */
  public ResourceDetail detail(String context, String kind, String namespace, String name) {
    KindDef def =
        registry.resolve(kind).orElseThrow(() -> new UnknownKindException(kind));
    ClusterSession session =
        connections
            .session(context)
            .orElseThrow(() -> new UnknownConnectionException(context));

    // def-aware routing (REQ-104.3): dynamic kinds resolve through their RDC
    // informer — session.informer(GenericKubernetesResource.class) cannot key
    // a CRD's group/version/plural watch.
    SharedIndexInformer<? extends HasMetadata> informer = def.informer(session);
    awaitSync(informer);
    SharedIndexInformer<Event> eventsInformer = session.informer(Event.class);
    awaitSync(eventsInformer);

    String ns = def.namespaced() ? namespace : null;
    HasMetadata object =
        def.list(session).stream()
            .filter(r -> matches(r, ns, name))
            .findFirst()
            .orElseThrow(() -> new ObjectNotFoundException(def.kindName(), name));

    Row row = def.toRow(context, object);
    List<Field> overview =
        def.columns().stream()
            .map(c -> new Field(c.key(), c.label(), row.cells().get(c.key())))
            .toList();

    List<EventEntry> events =
        session.list(Event.class).stream()
            .filter(e -> involves(e, object, def))
            .map(ResourceDetailService::toEntry)
            .sorted(Comparator.comparing((EventEntry e) -> parseTs(e.lastSeen())).reversed())
            .toList();

    return new ResourceDetail(
        context,
        def.kind(),
        def.kindName(),
        ns,
        name,
        row.uid(),
        overview,
        toYaml(object),
        events,
        KIND_TABS.getOrDefault(def.kind(), List.of()),
        metadataOf(object),
        conditionsOf(object),
        DetailSections.of(object));
  }

  /**
   * Generic metadata block (REQ-007 phase 6): labels, annotations,
   * ownerReferences and creationTimestamp straight from {@link ObjectMeta} —
   * identical for every kind incl. CRDs.
   */
  private static Metadata metadataOf(HasMetadata object) {
    ObjectMeta meta = object.getMetadata();
    List<OwnerRef> owners =
        meta.getOwnerReferences() == null
            ? List.of()
            : meta.getOwnerReferences().stream()
                .map(o -> new OwnerRef(o.getKind(), o.getName(), o.getUid(), o.getController()))
                .toList();
    return new Metadata(
        meta.getLabels() == null ? Map.of() : Map.copyOf(meta.getLabels()),
        meta.getAnnotations() == null ? Map.of() : Map.copyOf(meta.getAnnotations()),
        owners,
        meta.getCreationTimestamp());
  }

  /**
   * The object's {@code status.conditions} read via JSON path — generic for
   * typed kinds and CRDs alike (a CR's additionalProperties carry the same
   * document shape). Absent or non-array → empty list.
   */
  private static List<Condition> conditionsOf(HasMetadata object) {
    JsonNode conds = KubeJson.MAPPER.valueToTree(object).at("/status/conditions");
    if (!conds.isArray()) {
      return List.of();
    }
    List<Condition> out = new ArrayList<>();
    for (JsonNode c : conds) {
      out.add(
          new Condition(
              text(c, "type"), text(c, "status"), text(c, "reason"),
              text(c, "message"), text(c, "lastTransitionTime")));
    }
    return out;
  }

  private static String text(JsonNode n, String field) {
    JsonNode v = n.get(field);
    return v != null && v.isString() ? v.asString() : null;
  }

  private static boolean matches(HasMetadata resource, String namespace, String name) {
    ObjectMeta meta = resource.getMetadata();
    if (meta == null || !Objects.equals(meta.getName(), name)) {
      return false;
    }
    return namespace == null || Objects.equals(meta.getNamespace(), namespace);
  }

  /**
   * Involved-object match (REQ-007.4): the event's involvedObject must name
   * the object by API kind, namespace (namespaced kinds) and name; a uid
   * mismatch excludes events for an earlier generation of a same-named
   * object, while an event without a uid still matches.
   */
  static boolean involves(Event event, HasMetadata target, KindDef def) {
    ObjectReference ref = event.getInvolvedObject();
    ObjectMeta meta = target.getMetadata();
    if (ref == null || meta == null) {
      return false;
    }
    if (!Objects.equals(ref.getName(), meta.getName())) {
      return false;
    }
    if (!Objects.equals(ref.getKind(), def.kindName())) {
      return false;
    }
    if (def.namespaced() && !Objects.equals(ref.getNamespace(), meta.getNamespace())) {
      return false;
    }
    return ref.getUid() == null
        || meta.getUid() == null
        || ref.getUid().equals(meta.getUid());
  }

  private static EventEntry toEntry(Event event) {
    ObjectMeta meta = event.getMetadata();
    ObjectReference ref = event.getInvolvedObject();
    return new EventEntry(
        meta != null ? meta.getUid() : null,
        meta != null ? meta.getName() : null,
        event.getType(),
        event.getReason(),
        event.getMessage(),
        ref != null ? ref.getKind() + "/" + ref.getName() : null,
        event.getCount(),
        event.getFirstTimestamp(),
        lastSeen(event));
  }

  private static String lastSeen(Event event) {
    if (event.getLastTimestamp() != null) {
      return event.getLastTimestamp();
    }
    if (event.getEventTime() != null) {
      return event.getEventTime().getTime();
    }
    if (event.getSeries() != null && event.getSeries().getLastObservedTime() != null) {
      return event.getSeries().getLastObservedTime().getTime();
    }
    return null;
  }

  private static Instant parseTs(String ts) {
    try {
      return ts != null ? Instant.parse(ts) : Instant.EPOCH;
    } catch (DateTimeParseException e) {
      return Instant.EPOCH;
    }
  }

  private String toYaml(HasMetadata object) {
    try {
      // fabric8 8.x model types carry jackson-3-only serializers (Quantity,
      // IntOrString, …) — render through the shared mapper first so the
      // emitted YAML keeps its style (block, no doc marker, non-null).
      return yaml.writeValueAsString(KubeJson.MAPPER.valueToTree(object));
    } catch (JacksonException e) {
      throw new IllegalStateException("object not serializable to YAML", e);
    }
  }

  /** Bounded wait for the informer's initial list — never blocks past SYNC_WAIT. */
  private void awaitSync(SharedIndexInformer<?> informer) {
    long deadline = System.nanoTime() + SYNC_WAIT.toNanos();
    while (!informer.hasSynced() && System.nanoTime() < deadline) {
      try {
        Thread.sleep(20);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        return;
      }
    }
    if (!informer.hasSynced()) {
      log.warn(
          "informer for {} did not sync within {}",
          informer.getApiTypeClass().getSimpleName(),
          SYNC_WAIT);
    }
  }

  /** The addressed object is not in the informer cache — 404. */
  public static class ObjectNotFoundException extends RuntimeException {
    public ObjectNotFoundException(String kindName, String name) {
      super(kindName + " '" + name + "' not found");
    }
  }
}
