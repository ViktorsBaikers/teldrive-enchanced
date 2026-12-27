package migrations

import (
	"crypto/sha256"
	"encoding/hex"
	"io/fs"
	"maps"
	"slices"
	"strconv"
	"strings"
	"testing"
)

func TestServerVersionMinimum(t *testing.T) {
	t.Parallel()
	for version, supported := range map[int]bool{160009: false, 170000: true, 180007: true} {
		if err := checkServerVersion(version); (err == nil) != supported {
			t.Errorf("version %d: %v, supported = %v", version, err, supported)
		}
	}
}

func TestRenderedFilesQualifyConfiguredSchema(t *testing.T) {
	t.Parallel()

	rendered, err := renderedFiles("tenant_alpha")
	if err != nil {
		t.Fatalf("render migrations: %v", err)
	}
	entries, err := fs.ReadDir(rendered, ".")
	if err != nil {
		t.Fatalf("read rendered migrations: %v", err)
	}
	if len(entries) == 0 {
		t.Fatal("expected rendered migrations")
	}
	for _, entry := range entries {
		data, err := fs.ReadFile(rendered, entry.Name())
		if err != nil {
			t.Fatalf("read %s: %v", entry.Name(), err)
		}
		text := string(data)
		if strings.Contains(text, schemaTemplateMarker) {
			t.Fatalf("migration %s still contains schema marker", entry.Name())
		}
		if !strings.Contains(text, `"tenant_alpha".`) {
			t.Fatalf("migration %s does not contain qualified schema", entry.Name())
		}
	}
}

func TestRenderedFilesRejectInvalidSchema(t *testing.T) {
	t.Parallel()
	if _, err := renderedFiles(`tenant; DROP SCHEMA public`); err == nil {
		t.Fatal("expected invalid schema to fail")
	}
}

// Source controls complement, but never replace, the real restored Up/Down suites.
func TestLifecycleMigrationKeepsLegacyCutoverNarrow(t *testing.T) {
	data, err := Files.ReadFile("900017_lifecycle_receipts.sql")
	if err != nil {
		t.Fatal(err)
	}
	up, down, ok := strings.Cut(string(data), "-- +goose Down")
	if !ok {
		t.Fatal("lifecycle migration has no real Down")
	}
	exact := "UPDATE /* TEMPLATE: schema */upload_sessions\nSET terminal_failure_code = 'upload_destination_unknown'\nWHERE parent_id IS NULL AND state <> 'completed';"
	if strings.Count(up, exact) != 1 {
		t.Fatal("legacy cutover must only add unknown destination reason")
	}
	for _, forbidden := range []string{"DISABLE TRIGGER", "session_replication_role", "SET parent_id", "SET updated_at", "UPDATE /* TEMPLATE: schema */upload_parts"} {
		if strings.Contains(up, forbidden) {
			t.Fatalf("unsafe historical rewrite: %s", forbidden)
		}
	}
	guardEnd := strings.Index(down, "END $$;")
	firstDrop := strings.Index(down, "DROP ")
	if guardEnd < 0 || firstDrop <= guardEnd {
		t.Fatal("Down drops evidence before its transactional guard")
	}
	for _, table := range []string{"remote_write_receipts", "request_admissions", "import_batches", "import_destination_pins", "import_job_attempts", "channel_deletion_intents"} {
		if !strings.Contains(down[:guardEnd], "EXISTS (SELECT 1 FROM /* TEMPLATE: schema */"+table+")") {
			t.Fatalf("Down omits explicit evidence guard for %s", table)
		}
	}
	if !strings.Contains(down[:guardEnd], "upload_sessions WHERE terminal_failure_code IS NOT NULL") {
		t.Fatal("Down omits legacy unknown/terminal reason evidence")
	}
}

const mergeRule = "upstream migrations keep their numbers; fork migrations stay in 9000xx"

// upstreamMigrations pins upstream's files byte-for-byte: the fork never adds or
// edits a version below forkVersionBase. Update it only from upstream's own files.
var upstreamMigrations = map[string]string{
	"000001_init.sql":                            "ec360d7316087da48c3d496b46c1062cee2b4ff10bbab16782b6131af3b3b1bd",
	"000002_part_block_hashes.sql":               "0e3c4adb645b61ef9993e78b1607df70e362c219d55ca9396ae37af541035ab3",
	"000003_user_events.sql":                     "68805872f7ad6dc594e7205e4d4a9baa1016b6f17b7ae1ee10e56f1a24b7cb45",
	"000004_file_view_states.sql":                "f700ea333181e57c1d358de20215f34f5963cfce73e3c3e9758338a2e34236fd",
	"000005_unknown_upload_size.sql":             "0d20df1cc79310482bd30020a7c1c86fd7a37b2c5ca420f98bc7cb189573b692",
	"000006_access_control_and_sharing.sql":      "4ab259f49291d466ce9c1c9f5a353b1af318f9298538ad9659763d2aaae03852",
	"000007_remove_normalized_names.sql":         "6235e4c6469c2cb86d0770f14e239f35a0328a92d159c3d08292a937acd6537d",
	"000008_file_bookmarks.sql":                  "364805cade28cca7e82afddffce7bed585b0f76b396da284ed8bdf72d8bf9aaf",
	"000009_folder_sizes.sql":                    "74ee3a506fb94388b9ea371b83099de1d267f4bf893b25e8d5a287d41da84b0b",
	"000010_user_preferences.sql":                "c869cb2c589feaa081cd94fdb2404b0223e79feeeafd22fb109fe35d30cb2d0d",
	"000011_natural_name_sort.sql":               "0b31ef2967ab725b737f4f9b98cc0e91fcd3ccc8cc9af0f28ec2dd33adfc2bc9",
	"000012_share_download_sessions.sql":         "991ba91df6e2dd31ffb63c6611d8c47b995eeb7f82795a496a7abbd195a0bce4",
	"000013_embedded_tracks.sql":                 "1b78b28f9e337306af9f17ff0d541f9681186420b3bc809fe81ae52ee5580fc1",
	"000014_preferences_document.sql":            "9dded6979f5fa6ba01ae8d90cca2bc8da33a270bd0e93d2f40e39ca8d52ba932",
	"000015_upload_session_file_indexes.sql":     "8a9b1027dd2968d24740eb30c95dc532c56cbbbb991b473b964f2aff5034524e",
	"000016_upload_completion_receipts.sql":      "5b0722baee656cd59ca79f34eda69d8c059917e9f6901481021e43b2d1f22527",
	"000017_files_recent_updated_idx.sql":        "4e51b5b38f8c1f5005cf405fd115855056066d3ba2884c7c45b95dda356f2e74",
	"000018_drop_duplicate_file_parts_index.sql": "e5200b13d055bbc1d4266eba027870f371905e64f1d769f0bdea2631c06c2e75",
}

// forkMigrations pins the fork-owned files; adding one means updating this list.
var forkMigrations = []string{
	"900017_lifecycle_receipts.sql",
	"900018_ordered_events.sql",
	"900019_guarded_uploads.sql",
	"900020_rollup_and_cleanup_indexes.sql",
	"900021_event_append_batches.sql",
	"900022_legacy_purge_receipts.sql",
	"900023_receipt_attempt_release.sql",
	"900024_guarded_upload_detach.sql",
	"900025_receipt_lookup_indexes.sql",
	"900026_final_deletion_pending.sql",
	"900027_superseded_upload_receipts.sql",
	"900028_lost_file_parts.sql",
	"900029_folder_events.sql",
	"900030_bot_provision_report.sql",
	"900031_confirmed_lost_parts.sql",
	"900032_recent_files_index.sql",
	"900033_database_copy.sql",
	"900034_damaged_parts.sql",
}

func TestMigrationNumberingReservesForkRange(t *testing.T) {
	entries, err := fs.ReadDir(Files, ".")
	if err != nil {
		t.Fatal(err)
	}
	upstream := map[string]string{}
	var fork []string
	for _, entry := range entries {
		name := entry.Name()
		version, err := strconv.Atoi(strings.SplitN(name, "_", 2)[0])
		if err != nil || len(name) < 8 || name[6] != '_' {
			t.Fatalf("%s: migration name must start with a 6-digit version; %s", name, mergeRule)
		}
		if version >= forkVersionBase {
			fork = append(fork, name)
			continue
		}
		if version != len(upstream)+1 {
			t.Fatalf("%s: upstream versions must be contiguous from 1 without duplicates, want %06d; %s", name, len(upstream)+1, mergeRule)
		}
		data, err := Files.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		sum := sha256.Sum256(data)
		upstream[name] = hex.EncodeToString(sum[:])
	}
	if !maps.Equal(upstream, upstreamMigrations) {
		t.Fatalf("migrations below %d differ from the upstream pin (fork added or edited one?); %s", forkVersionBase, mergeRule)
	}
	if !slices.Equal(fork, forkMigrations) {
		t.Fatalf("fork migrations %v differ from pin %v; %s", fork, forkMigrations, mergeRule)
	}
}
