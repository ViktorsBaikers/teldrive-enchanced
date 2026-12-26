package jobs

import (
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"
)

func TestUploadCleanupSweepMetadata(t *testing.T) {
	t.Parallel()
	args := UploadCleanupSweepArgs{}
	if args.Kind() != UploadCleanupSweepKind {
		t.Fatalf("Kind() = %q", args.Kind())
	}
	opts := args.InsertOpts()
	if opts.Queue != CleanupQueue || opts.MaxAttempts != 3 || opts.Priority != 2 {
		t.Fatalf("InsertOpts() = %#v", opts)
	}
	worker := &UploadCleanupWorker{}
	if got := worker.Timeout(nil); got != 2*time.Hour {
		t.Fatalf("Timeout() = %v", got)
	}
}

func TestTrashCleanupPeriodicTemplate(t *testing.T) {
	t.Parallel()
	runtime := &Runtime{purgeEnabled: true}
	for _, template := range runtime.PeriodicJobCatalog() {
		if template.Kind != TrashCleanupSweepKind {
			continue
		}
		if template.ID != trashCleanupPeriodicID || template.DefaultCronExpression != trashCleanupDefaultCron {
			t.Fatalf("trash template = %#v", template)
		}
		if got := string(template.DefaultArgs["retention"]); got != `"720h"` {
			t.Fatalf("trash retention arg = %s", got)
		}
		if len(template.DefaultArgs) != 1 {
			t.Fatalf("trash args = %#v", template.DefaultArgs)
		}
		return
	}
	t.Fatal("trash cleanup periodic template not found")
}

func TestEventCleanupPeriodicTemplate(t *testing.T) {
	t.Parallel()
	runtime := &Runtime{}
	for _, template := range runtime.PeriodicJobCatalog() {
		if template.Kind != EventCleanupKind {
			continue
		}
		if template.ID != eventCleanupPeriodicID || template.DefaultCronExpression != "0 0 * * *" {
			t.Fatalf("event cleanup template = %#v", template)
		}
		if got := string(template.DefaultArgs["retention"]); got != `"`+eventCleanupDefaultRetention+`"` {
			t.Fatalf("event cleanup retention arg = %s", got)
		}
		return
	}
	t.Fatal("event cleanup periodic template not found")
}

func TestPendingDeletionCleanupPeriodicTemplate(t *testing.T) {
	t.Parallel()
	runtime := &Runtime{purgeEnabled: true}
	for _, template := range runtime.PeriodicJobCatalog() {
		if template.Kind != PurgeSweepKind {
			continue
		}
		if template.Label != "Pending deletion cleanup" || template.DefaultCronExpression != pendingDeletionCleanupDefaultCron {
			t.Fatalf("pending deletion template = %#v", template)
		}
		if template.DefaultCronExpression != "@every 12h" {
			t.Fatalf("pending deletion schedule = %q", template.DefaultCronExpression)
		}
		if len(template.DefaultArgs) != 0 {
			t.Fatalf("pending deletion args = %#v", template.DefaultArgs)
		}
		return
	}
	t.Fatal("pending deletion cleanup periodic template not found")
}

func TestRuntimeRejectsMissingDependencies(t *testing.T) {
	t.Parallel()
	if _, err := NewRuntime(nil, nil, nil); !errors.Is(err, ErrRuntimeNotConfigured) {
		t.Fatalf("NewRuntime() error = %v", err)
	}
	var runtime *Runtime
	if err := runtime.Start(nil); !errors.Is(err, ErrRuntimeNotConfigured) {
		t.Fatalf("Start() error = %v", err)
	}
	if err := runtime.Stop(nil); !errors.Is(err, ErrRuntimeNotConfigured) {
		t.Fatalf("Stop() error = %v", err)
	}
	if err := runtime.InsertCleanup(nil); !errors.Is(err, ErrRuntimeNotConfigured) {
		t.Fatalf("InsertCleanup() error = %v", err)
	}
}

// Every worker registered with River must be classified: workers that call Telegram or
// walk a channel must outlive River's 1-minute default JobTimeout.
func TestLongRunningWorkersDeclareTimeout(t *testing.T) {
	t.Parallel()
	longRunning := map[string]time.Duration{
		"UploadSourceWorker":                 (&UploadSourceWorker{}).Timeout(nil),
		"UploadBatchWorker":                  (&UploadBatchWorker{}).Timeout(nil),
		"PendingFilePurgeWorker":             (&PendingFilePurgeWorker{}).Timeout(nil),
		"TrashCleanupWorker":                 (&TrashCleanupWorker{}).Timeout(nil),
		"OrphanedTelegramPartsCleanupWorker": (&OrphanedTelegramPartsCleanupWorker{}).Timeout(nil),
		"LibraryCheckWorker":                 (&LibraryCheckWorker{}).Timeout(nil),
		"NewFilesCheckWorker":                (&NewFilesCheckWorker{}).Timeout(nil),
		"UploadCleanupWorker":                (&UploadCleanupWorker{}).Timeout(nil),
		"BotProvisionWorker":                 (&BotProvisionWorker{}).Timeout(nil),
		"BotHealthWorker":                    (&BotHealthWorker{}).Timeout(nil),
	}
	exceptions := map[string]struct {
		got, want time.Duration
		reason    string
	}{
		"ReceiptCleanupWorker": {(&ReceiptCleanupWorker{}).Timeout(nil), 5 * time.Second, "deletes run inside a fixed 5s RecoverWithinBudget budget; unfinished receipts are re-queued"},
	}
	shortDBOnly := map[string]bool{"ReceiptDiscoverySweepWorker": true, "EventCleanupWorker": true, "FolderSizeRollupWorker": true}

	classified := map[string]int{}
	for name, timeout := range longRunning {
		classified[name]++
		if timeout <= time.Minute {
			t.Errorf("%s Timeout() = %s, want > %s", name, timeout, time.Minute)
		}
	}
	for name, e := range exceptions {
		classified[name]++
		if e.got != e.want {
			t.Errorf("%s Timeout() = %s, want exactly %s (%s)", name, e.got, e.want, e.reason)
		}
	}
	for name := range shortDBOnly {
		classified[name]++
	}
	registered := registeredWorkerConstructors(t)
	for name := range registered {
		if classified[name] != 1 {
			t.Errorf("registered worker %s is classified %d times, want exactly once", name, classified[name])
		}
	}
	for name := range classified {
		if !registered[name] {
			t.Errorf("classified worker %s is not registered with River", name)
		}
	}
}

// registeredWorkerConstructors lists the New<X>Worker constructors passed to
// river.AddWorker/AddWorkerSafely in this package's production sources.
func registeredWorkerConstructors(t *testing.T) map[string]bool {
	t.Helper()
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	pattern := regexp.MustCompile(`river\.AddWorker(?:Safely)?\(\s*\w+,\s*New(\w+Worker)\(`)
	registered := map[string]bool{}
	for _, file := range files {
		if strings.HasSuffix(file, "_test.go") {
			continue
		}
		source, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		for _, match := range pattern.FindAllSubmatch(source, -1) {
			registered[string(match[1])] = true
		}
	}
	if len(registered) == 0 {
		t.Fatal("no registered River workers found")
	}
	return registered
}

func TestLongSweepsUseTheirOwnQueue(t *testing.T) {
	t.Parallel()
	if got := (PurgeSweepArgs{}).InsertOpts().Queue; got != SweepQueue {
		t.Fatalf("PurgeSweepArgs queue = %q, want %q", got, SweepQueue)
	}
	if got := (OrphanCleanupArgs{}).InsertOpts().Queue; got != SweepQueue {
		t.Fatalf("OrphanCleanupArgs queue = %q, want %q", got, SweepQueue)
	}
	queues := runtimeQueues()
	if got := queues[SweepQueue].MaxWorkers; got != 2 {
		t.Fatalf("%s MaxWorkers = %d, want 2", SweepQueue, got)
	}
	if got := queues[CleanupQueue].MaxWorkers; got != 2 {
		t.Fatalf("%s MaxWorkers = %d, want 2", CleanupQueue, got)
	}
	runtime := &Runtime{purgeEnabled: true, orphanCleanupEnabled: true}
	seen := 0
	for _, template := range runtime.PeriodicJobCatalog() {
		if template.Kind == PurgeSweepKind || template.Kind == OrphanCleanupKind {
			seen++
			if template.DefaultQueue != SweepQueue {
				t.Fatalf("%s default queue = %q, want %q", template.Kind, template.DefaultQueue, SweepQueue)
			}
		}
	}
	if seen != 2 {
		t.Fatalf("sweep templates = %d, want 2", seen)
	}
}
