package io.github.fifty280.cluster.pilot.kubeconfig.saved;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import io.github.fifty280.cluster.pilot.cluster.ConnectionOwnerResolver;
import io.github.fifty280.cluster.pilot.kubeconfig.saved.SavedKubeconfigStore.DuplicateNameException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * REQ-305.1 — local-mode saved-kubeconfig store: managed copies under
 * {@code ~/.clusterpilot/kubeconfigs/} with a JSON {@code manifest.json} keyed by
 * owner. Covers the persist/reload round-trip of entry metadata and
 * kubeconfig bytes, owner-only (0600) file permissions, duplicate-name
 * conflicts (within and across owners — the file namespace is shared),
 * malformed-content rejection without partial writes, delete of file +
 * manifest entry, malformed-manifest tolerance (empty + warn, never a
 * crash), and manifest-write atomicity.
 */
class FileSavedKubeconfigStoreIT {

  private static final String LOCAL = ConnectionOwnerResolver.LOCAL;

  /** Minimal kubeconfig declaring one context — {@link
   * io.github.fifty280.cluster.pilot.cluster.KubeconfigContexts#isParseable} accepts it. */
  private static final byte[] KUBECONFIG =
      """
      apiVersion: v1
      kind: Config
      clusters:
      - name: dev
        cluster:
          server: https://dev.example.com:6443
      contexts:
      - name: dev
        context:
          cluster: dev
          user: dev
      current-context: dev
      users:
      - name: dev
        user:
          token: placeholder-token
      """
          .getBytes(java.nio.charset.StandardCharsets.UTF_8);

  private static final byte[] OTHER_KUBECONFIG =
      """
      apiVersion: v1
      kind: Config
      clusters:
      - name: prod
        cluster:
          server: https://prod.example.com:6443
      contexts:
      - name: prod
        context:
          cluster: prod
          user: prod
      current-context: prod
      users:
      - name: prod
        user:
          token: placeholder-token-2
      """
          .getBytes(java.nio.charset.StandardCharsets.UTF_8);

  @TempDir Path dir;
  private Path storeDir;
  private Path manifest;

  @BeforeEach
  void setUp() {
    storeDir = dir.resolve(".clusterpilot").resolve("kubeconfigs");
    manifest = storeDir.resolve("manifest.json");
  }

  private FileSavedKubeconfigStore store() {
    return new FileSavedKubeconfigStore(storeDir);
  }

  private static SavedKubeconfigEntry entry(String name) {
    return new SavedKubeconfigEntry(name, "upload:" + name + ".yaml", Instant.parse("2026-11-16T10:00:00Z"), null);
  }

  @Test
  void save_writes_kubeconfig_file_and_manifest_then_reload_round_trips() throws Exception {
    SavedKubeconfigEntry saved = store().save(LOCAL, entry("web"), KUBECONFIG);

    // Managed copy on disk at <dir>/<name>.kubeconfig holding the bytes.
    Path copy = storeDir.resolve("web.kubeconfig");
    assertThat(copy).exists();
    assertThat(Files.readAllBytes(copy)).isEqualTo(KUBECONFIG);
    assertThat(saved.file()).isEqualTo("web.kubeconfig");

    // Manifest records the metadata — {name, source, addedAt} + file ref.
    assertThat(manifest).exists();
    JsonNode doc = new ObjectMapper().readTree(manifest.toFile());
    JsonNode mine = doc.get(LOCAL);
    assertThat(mine).hasSize(1);
    JsonNode recorded = mine.get(0);
    assertThat(recorded.get("name").asString()).isEqualTo("web");
    assertThat(recorded.get("source").asString()).isEqualTo("upload:web.yaml");
    assertThat(recorded.get("addedAt").asString()).isEqualTo("2026-11-16T10:00:00Z");
    assertThat(recorded.get("file").asString()).isEqualTo("web.kubeconfig");

    // A fresh instance reads the manifest + copy — persistence, not memory.
    FileSavedKubeconfigStore reloaded = store();
    assertThat(reloaded.list(LOCAL)).containsExactly(saved);
    assertThat(reloaded.get(LOCAL, "web")).contains(saved);
    assertThat(reloaded.content(LOCAL, "web")).contains(KUBECONFIG);
  }

  @Test
  void kubeconfig_file_has_owner_only_permissions() throws Exception {
    store().save(LOCAL, entry("web"), KUBECONFIG);

    Path copy = storeDir.resolve("web.kubeconfig");
    try {
      // toString renders e.g. "rw-------"
      assertThat(PosixFilePermissions.toString(Files.getPosixFilePermissions(copy)))
          .isEqualTo("rw-------");
    } catch (UnsupportedOperationException e) {
      // Non-POSIX filesystem (e.g. Windows default store): the store's
      // documented fallback applies — nothing to assert on permissions.
      assumeTrue(false, "non-POSIX filesystem — 0600 check not applicable");
    }
  }

  @Test
  void manifest_carries_metadata_only_never_kubeconfig_bytes() throws Exception {
    store().save(LOCAL, entry("web"), KUBECONFIG);

    String manifestText = Files.readString(manifest);
    assertThat(manifestText).doesNotContain("dev.example.com");
    assertThat(manifestText).doesNotContain("placeholder-token");
    assertThat(manifestText).doesNotContain("certificate-authority");
  }

  @Test
  void missing_dir_yields_empty_store_without_touching_disk() {
    assertThat(store().list(LOCAL)).isEmpty();
    assertThat(store().get(LOCAL, "ghost")).isEmpty();
    assertThat(store().content(LOCAL, "ghost")).isEmpty();
    assertThat(store().delete(LOCAL, "ghost")).isFalse();
    assertThat(storeDir)
        .as("reads must not materialize the store dir or the manifest")
        .doesNotExist();
  }

  @Test
  void save_with_duplicate_name_throws_conflict() {
    store().save(LOCAL, entry("web"), KUBECONFIG);

    assertThatThrownBy(() -> store().save(LOCAL, entry("web"), OTHER_KUBECONFIG))
        .isInstanceOf(DuplicateNameException.class)
        .hasMessageContaining("web");

    assertThat(store().list(LOCAL))
        .as("the conflicting save must not overwrite the original")
        .containsExactly(entry("web"));
    assertThat(store().content(LOCAL, "web")).contains(KUBECONFIG);
  }

  @Test
  void entries_are_namespaced_per_owner_but_file_names_are_global() {
    store().save(LOCAL, entry("web"), KUBECONFIG);
    store().save("other-owner", entry("db"), OTHER_KUBECONFIG);

    assertThat(store().list(LOCAL)).containsExactly(entry("web"));
    assertThat(store().list("other-owner")).containsExactly(entry("db"));
    assertThat(store().get("third-owner", "web")).isEmpty();
    assertThat(store().content("third-owner", "web")).isEmpty();
    assertThat(store().delete("third-owner", "web")).isFalse();
    assertThat(store().list(LOCAL))
        .as("a foreign-owner delete must not disturb the record")
        .hasSize(1);

    // The directory's file namespace is shared — a same name under a
    // different owner would clobber <dir>/web.kubeconfig, so it conflicts.
    assertThatThrownBy(() -> store().save("other-owner", entry("web"), OTHER_KUBECONFIG))
        .isInstanceOf(DuplicateNameException.class)
        .hasMessageContaining("web");
  }

  @Test
  void save_with_name_differing_only_by_case_conflicts_on_the_shared_file() {
    store().save(LOCAL, entry("web"), KUBECONFIG);

    // web.kubeconfig and Web.kubeconfig are the same inode on
    // case-insensitive filesystems (macOS APFS default, Windows) — the
    // second save must conflict rather than silently overwrite the first
    // entry's credential copy.
    assertThatThrownBy(() -> store().save(LOCAL, entry("Web"), OTHER_KUBECONFIG))
        .isInstanceOf(DuplicateNameException.class)
        .hasMessageContaining("Web");

    assertThat(store().list(LOCAL)).containsExactly(entry("web"));
    assertThat(store().content(LOCAL, "web"))
        .as("the conflicting save must not clobber the original copy")
        .contains(KUBECONFIG);
  }

  @Test
  void delete_that_cannot_remove_the_copy_keeps_the_manifest_entry() throws Exception {
    store().save(LOCAL, entry("web"), KUBECONFIG);

    // Replace the copy with a non-empty directory: deleteIfExists fails with
    // DirectoryNotEmptyException — the same observable failure as a locked
    // or read-only credential file.
    Path copy = storeDir.resolve("web.kubeconfig");
    Files.delete(copy);
    Files.createDirectories(copy);
    Files.writeString(copy.resolve("occupant"), "x");

    assertThatThrownBy(() -> store().delete(LOCAL, "web"))
        .as("the failed removal must surface, not silently drop the record")
        .isInstanceOf(UncheckedIOException.class);

    assertThat(store().list(LOCAL))
        .as("the manifest entry must survive so the stranded copy stays tracked")
        .containsExactly(entry("web"));

    // Once the obstruction is gone the delete retries cleanly.
    Files.delete(copy.resolve("occupant"));
    assertThat(store().delete(LOCAL, "web")).isTrue();
    assertThat(store().list(LOCAL)).isEmpty();
    assertThat(copy).doesNotExist();
  }

  @Test
  void one_malformed_manifest_entry_does_not_hide_or_orphan_siblings() throws Exception {
    store().save(LOCAL, entry("web"), KUBECONFIG);
    store().save(LOCAL, entry("db"), OTHER_KUBECONFIG);

    // Hand-edit in a poisoned entry (record validation fails on its file)
    // between two valid ones — it alone must be dropped.
    Files.writeString(
        manifest,
        """
        {"local": [
          {"name": "web", "source": "upload:web.yaml", "addedAt": "2026-11-16T10:00:00Z", "file": "web.kubeconfig"},
          {"name": "evil", "source": "hand-edit", "addedAt": "2026-11-16T10:00:00Z", "file": "../outside.kubeconfig"},
          {"name": "db", "source": "upload:db.yaml", "addedAt": "2026-11-16T10:00:00Z", "file": "db.kubeconfig"}
        ]}
        """);

    assertThat(store().list(LOCAL))
        .as("the poisoned entry is skipped; its valid siblings still load")
        .containsExactly(entry("web"), entry("db"));

    // The next save must keep the siblings tracked — persisting a manifest
    // that dropped them would orphan their credential copies on disk.
    store().save(LOCAL, entry("new"), KUBECONFIG);
    assertThat(store().list(LOCAL))
        .containsExactly(entry("web"), entry("db"), entry("new"));
    assertThat(store().content(LOCAL, "web")).contains(KUBECONFIG);
    assertThat(store().content(LOCAL, "db")).contains(OTHER_KUBECONFIG);
  }

  @Test
  void null_manifest_array_element_is_skipped_and_every_operation_survives() throws Exception {
    store().save(LOCAL, entry("web"), KUBECONFIG);

    // A hand-edited JSON null element must be tolerated like any other
    // malformed entry: treeToValue returns null for a NullNode without
    // throwing, so without an explicit guard entries.add(null) poisons
    // the list and every op NPEs (List.copyOf in list, e.name() in the
    // rest) — bricking the store, save included, until manual cleanup.
    Files.writeString(
        manifest,
        """
        {"local": [
          null,
          {"name": "web", "source": "upload:web.yaml", "addedAt": "2026-11-16T10:00:00Z", "file": "web.kubeconfig"}
        ]}
        """);

    FileSavedKubeconfigStore store = store();
    assertThat(store.list(LOCAL))
        .as("the null element is skipped; its valid sibling still lists")
        .containsExactly(entry("web"));
    assertThat(store.get(LOCAL, "web")).contains(entry("web"));
    assertThat(store.content(LOCAL, "web")).contains(KUBECONFIG);
    assertThat(store.delete(LOCAL, "ghost")).isFalse();

    // save is the documented self-heal path — it must survive the poisoned
    // manifest and persist a clean document (no null elements left).
    store.save(LOCAL, entry("db"), OTHER_KUBECONFIG);
    assertThat(store.list(LOCAL)).containsExactly(entry("web"), entry("db"));
    assertThat(store.content(LOCAL, "db")).contains(OTHER_KUBECONFIG);
    JsonNode doc = new ObjectMapper().readTree(manifest.toFile());
    assertThat(doc.get(LOCAL)).hasSize(2);
    for (JsonNode element : doc.get(LOCAL)) {
      assertThat(element.isNull())
          .as("the self-healed manifest must not contain null elements")
          .isFalse();
    }
  }

  @Test
  void delete_removes_file_and_manifest_entry() throws Exception {
    store().save(LOCAL, entry("web"), KUBECONFIG);
    store().save(LOCAL, entry("db"), OTHER_KUBECONFIG);

    assertThat(store().delete(LOCAL, "web")).isTrue();
    assertThat(store().delete(LOCAL, "web")).isFalse();

    assertThat(storeDir.resolve("web.kubeconfig")).doesNotExist();
    assertThat(storeDir.resolve("db.kubeconfig")).exists();
    assertThat(store().list(LOCAL)).containsExactly(entry("db"));
    assertThat(store().content(LOCAL, "web")).isEmpty();
  }

  @Test
  void malformed_kubeconfig_rejected_without_partial_write() throws Exception {
    byte[] garbage = "{ this is not a kubeconfig [".getBytes(java.nio.charset.StandardCharsets.UTF_8);

    assertThatThrownBy(() -> store().save(LOCAL, entry("bad"), garbage))
        .isInstanceOf(IllegalArgumentException.class);

    // Neither the copy nor any manifest entry may exist.
    assertThat(storeDir.resolve("bad.kubeconfig")).doesNotExist();
    assertThat(store().list(LOCAL)).isEmpty();
    if (Files.exists(storeDir)) {
      try (var entries = Files.list(storeDir)) {
        assertThat(entries.map(p -> p.getFileName().toString()))
            .as("a rejected save leaves no files behind")
            .isEmpty();
      }
    }
  }

  @Test
  void kubeconfig_without_contexts_is_rejected() {
    byte[] contextless =
        "apiVersion: v1\nkind: Config\nclusters: []\n".getBytes(java.nio.charset.StandardCharsets.UTF_8);

    assertThatThrownBy(() -> store().save(LOCAL, entry("empty"), contextless))
        .isInstanceOf(IllegalArgumentException.class);
    assertThat(store().list(LOCAL)).isEmpty();
  }

  @Test
  void malformed_manifest_yields_empty_store_and_recovers_on_next_write() throws Exception {
    Files.createDirectories(storeDir);
    Files.writeString(manifest, "{ this is not json [");

    assertThat(store().list(LOCAL))
        .as("a corrupt manifest reads as empty — never a crash")
        .isEmpty();
    assertThat(store().get(LOCAL, "web")).isEmpty();

    // The store must recover: the next save overwrites the garbage and a
    // fresh instance reads it back.
    store().save(LOCAL, entry("web"), KUBECONFIG);
    assertThat(store().list(LOCAL)).containsExactly(entry("web"));
    assertThat(store().content(LOCAL, "web")).contains(KUBECONFIG);
  }

  @Test
  void manifest_entry_whose_file_is_missing_still_lists_but_has_no_content() throws Exception {
    store().save(LOCAL, entry("web"), KUBECONFIG);
    Files.delete(storeDir.resolve("web.kubeconfig"));

    assertThat(store().list(LOCAL))
        .as("metadata survives a lost copy — the entry still lists")
        .containsExactly(entry("web"));
    assertThat(store().content(LOCAL, "web")).isEmpty();
  }

  @Test
  void manifest_entry_with_escaping_file_path_is_not_followed() throws Exception {
    // A hand-edited manifest must never turn content() into a path-traversal
    // read outside the store dir.
    Files.createDirectories(storeDir);
    Files.writeString(
        manifest,
        """
        {"local": [{"name": "evil", "source": "hand-edit", "addedAt": "2026-11-16T10:00:00Z", "file": "../outside.kubeconfig"}]}
        """);
    Files.writeString(dir.resolve(".clusterpilot").resolve("outside.kubeconfig"), "secret-bytes");

    assertThat(store().content(LOCAL, "evil"))
        .as("a file reference escaping the store dir must not be read")
        .isEmpty();
  }

  @Test
  void failed_manifest_write_leaves_the_last_good_manifest_intact() throws Exception {
    store().save(LOCAL, entry("web"), KUBECONFIG);
    String before = Files.readString(manifest);

    // Occupy the manifest temp-file slot with a non-empty directory: the
    // write fails before the move, and the real manifest must be untouched.
    Path tmp = Path.of(manifest + ".tmp");
    Files.createDirectories(tmp);
    Files.writeString(tmp.resolve("occupant"), "x");

    assertThatThrownBy(() -> store().save(LOCAL, entry("db"), OTHER_KUBECONFIG))
        .isInstanceOf(UncheckedIOException.class);

    assertThat(Files.readString(manifest)).isEqualTo(before);
    assertThat(store().list(LOCAL))
        .as("a torn write must not corrupt the existing manifest")
        .containsExactly(entry("web"));

    // And once the obstruction is gone, writes proceed normally.
    Files.delete(tmp.resolve("occupant"));
    Files.delete(tmp);
    store().save(LOCAL, entry("db"), OTHER_KUBECONFIG);
    assertThat(store().list(LOCAL)).hasSize(2);
  }

  @Test
  void successful_write_leaves_no_temp_files() throws Exception {
    store().save(LOCAL, entry("web"), KUBECONFIG);

    try (var entries = Files.list(storeDir)) {
      assertThat(entries.map(p -> p.getFileName().toString()))
          .containsExactlyInAnyOrder("manifest.json", "web.kubeconfig");
    }
  }

  @Test
  void entry_record_validates_its_fields() {
    assertThatThrownBy(() -> new SavedKubeconfigEntry(" ", "src", Instant.now(), null))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new SavedKubeconfigEntry("a/b", "src", Instant.now(), null))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new SavedKubeconfigEntry("..", "src", Instant.now(), null))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new SavedKubeconfigEntry("n", " ", Instant.now(), null))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new SavedKubeconfigEntry("n", "src", null, null))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new SavedKubeconfigEntry("n", "src", Instant.now(), "../x"))
        .isInstanceOf(IllegalArgumentException.class);

    // A null file defaults to the canonical <name>.kubeconfig reference.
    assertThat(new SavedKubeconfigEntry("n", "src", Instant.now(), null).file())
        .isEqualTo("n.kubeconfig");
  }

  @Test
  void file_must_be_a_managed_copy_name_not_a_reserved_or_hostile_one() {
    // file must look like a managed copy (<x>.kubeconfig) — never the
    // manifest itself, a temp file, a Windows drive/ADS path, or a bare name.
    assertThatThrownBy(() -> new SavedKubeconfigEntry("n", "src", Instant.now(), "manifest.json"))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(
            () -> new SavedKubeconfigEntry("n", "src", Instant.now(), "manifest.json.tmp"))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new SavedKubeconfigEntry("n", "src", Instant.now(), "n.kubeconfig.tmp"))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new SavedKubeconfigEntry("n", "src", Instant.now(), "C:foo"))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new SavedKubeconfigEntry("n", "src", Instant.now(), "no-suffix"))
        .isInstanceOf(IllegalArgumentException.class);
    // The bare suffix — an empty stem — is a manifest-only shape the store
    // would never write (every copy name derives from a NAME_PATTERN name,
    // which starts alphanumeric) and lands as a Unix-hidden file.
    assertThatThrownBy(() -> new SavedKubeconfigEntry("n", "src", Instant.now(), ".kubeconfig"))
        .isInstanceOf(IllegalArgumentException.class);

    // A plain <x>.kubeconfig filename is still accepted.
    assertThat(new SavedKubeconfigEntry("n", "src", Instant.now(), "other.kubeconfig").file())
        .isEqualTo("other.kubeconfig");
  }

  @Test
  void owner_strings_that_escape_the_dir_are_rejected() {
    // Owner names a path segment for reads/writes — reject traversal up front
    // even though local mode only ever passes ConnectionOwnerResolver.LOCAL.
    assertThatThrownBy(() -> store().save("../evil", entry("web"), KUBECONFIG))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> store().list("../evil"))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void saved_entries_returned_by_save_equal_get_and_list() {
    SavedKubeconfigEntry saved = store().save(LOCAL, entry("web"), KUBECONFIG);

    assertThat(saved.name()).isEqualTo("web");
    assertThat(saved.source()).isEqualTo("upload:web.yaml");
    assertThat(saved.addedAt()).isEqualTo(Instant.parse("2026-11-16T10:00:00Z"));
    assertThat(store().get(LOCAL, "web")).contains(saved);
    assertThat(store().list(LOCAL)).containsExactly(saved);
  }
}
