//go:build integration

package jobs_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/riverqueue/river"

	"github.com/tgdrive/teldrive/v2/internal/bots"
	"github.com/tgdrive/teldrive/v2/internal/catalog"
	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/jobs"
	"github.com/tgdrive/teldrive/v2/internal/secureblob"
	"github.com/tgdrive/teldrive/v2/internal/telegramstore"
	fixture "github.com/tgdrive/teldrive/v2/internal/testutil/lifecycle"
	"github.com/tgdrive/teldrive/v2/internal/uploads"
)

func TestDiagnoseBrokenContentIsReadOnly(t *testing.T) {
	f := newCleanupFixture(t)
	ctx := context.Background()
	fileID := uuid.New()
	if _, err := f.pool.Exec(ctx, `INSERT INTO files(id,user_id,name,kind,size,status,mod_time) VALUES($1,1001,'broken.bin','file',5,'active',now())`, fileID); err != nil {
		t.Fatal(err)
	}
	if _, err := f.pool.Exec(ctx, `INSERT INTO file_parts(file_id,part_no,channel_id,message_id) VALUES($1,1,9001,77)`, fileID); err != nil {
		t.Fatal(err)
	}
	f.storage.pages[9001] = []telegramstore.DocumentMessagePage{{Exhausted: true}}
	var partsBefore, partsAfter int
	if err := f.pool.QueryRow(ctx, `SELECT count(*) FROM file_parts`).Scan(&partsBefore); err != nil {
		t.Fatal(err)
	}
	broken, err := jobs.DiagnoseBrokenContent(ctx, f.pool, f.storage)
	if err != nil {
		t.Fatalf("DiagnoseBrokenContent() error = %v", err)
	}
	if len(broken) != 1 || broken[0].FileID != fileID.String() || len(broken[0].MissingMessageIDs) != 1 || broken[0].MissingMessageIDs[0] != 77 {
		t.Fatalf("broken = %#v", broken)
	}
	if err := f.pool.QueryRow(ctx, `SELECT count(*) FROM file_parts`).Scan(&partsAfter); err != nil {
		t.Fatal(err)
	}
	if partsAfter != partsBefore {
		t.Fatalf("diagnostic changed file_parts: before=%d after=%d", partsBefore, partsAfter)
	}
}

// The channels of a user who is signed out of Telegram fail once and at once; those of others are swept.
func TestSweepSkipsTheChannelsOfASignedOutUser(t *testing.T) {
	f := newCleanupFixture(t)
	ctx := context.Background()
	if _, err := f.pool.Exec(ctx, "INSERT INTO channels(channel_id,user_id,name) VALUES(9004,1001,'second of the first user')"); err != nil {
		t.Fatal(err)
	}
	f.storage.listError[9001], f.storage.listError[9004] = telegramstore.ErrSignedOut, telegramstore.ErrSignedOut
	err := jobs.NewOrphanedTelegramPartsCleanupWorker(f.pool, f.policy, f.storage, 7*24*time.Hour).Work(ctx, &river.Job[jobs.OrphanCleanupArgs]{})
	if cancel := new(river.JobCancelError); !errors.Is(err, telegramstore.ErrSignedOut) || !errors.As(err, &cancel) {
		t.Errorf("sweep = %v, want a cancelled job that names the sign-in", err)
	}
	var asked []int64
	for _, request := range f.storage.requests {
		asked = append(asked, request.ChannelID)
	}
	if want := []int64{9001, 9002, 9003}; !slices.Equal(asked, want) {
		t.Errorf("asked for the channels %v, want %v", asked, want)
	}
}

// One failed page must not end the listing of a channel, nor start it again.
func TestListingsGoOnAfterAFailedPage(t *testing.T) {
	f := newCleanupFixture(t)
	ctx := context.Background()
	f.storage.pages[9001] = []telegramstore.DocumentMessagePage{{BeforeID: 200}, {BeforeID: 100}, {Exhausted: true}}
	failed := false
	f.storage.onList = func() {
		delete(f.storage.listError, 9001)
		if last := f.storage.requests[len(f.storage.requests)-1]; !failed && last.ChannelID == 9001 && last.BeforeID == 200 {
			failed = true
			f.storage.listError[9001] = errors.New("connection lost")
		}
	}
	for name, list := range map[string]func() error{
		"diagnosis": func() error {
			_, err := jobs.DiagnoseBrokenContent(ctx, f.pool, f.storage)
			return err
		},
		"sweep": func() error {
			_, err := recordedCleanup(t, f.pool, jobs.NewOrphanedTelegramPartsCleanupWorker(f.pool, f.policy, f.storage, 7*24*time.Hour), jobs.OrphanCleanupArgs{})
			return err
		},
	} {
		f.storage.requests, failed = nil, false
		if err := list(); err != nil {
			t.Errorf("%s: %v", name, err)
		}
		var befores []int64
		for _, request := range f.storage.requests {
			if request.ChannelID == 9001 {
				befores = append(befores, request.BeforeID)
			}
		}
		if want := []int64{0, 200, 200, 100}; !slices.Equal(befores, want) {
			t.Errorf("%s asked for the pages below %v, want %v", name, befores, want)
		}
	}
}

// The listing starts at the newest message, so it lacks the messages of a file that was completed meanwhile.
func TestBrokenFilesLeaveOutAFileCompletedDuringTheListing(t *testing.T) {
	f := newCleanupFixture(t)
	ctx := context.Background()
	add := func(name string, message int64) string {
		id := uuid.New()
		if _, err := f.pool.Exec(ctx, `WITH f AS (INSERT INTO files(id,user_id,name,kind,size,status,mod_time) VALUES($1,1001,$2,'file',5,'active',now()) RETURNING id)
INSERT INTO file_parts(file_id,part_no,channel_id,message_id) SELECT id,1,9001,$3 FROM f`, id, name, message); err != nil {
			t.Fatal(err)
		}
		return id.String()
	}
	broken := add("broken.bin", 77)
	f.storage.pages[9001] = []telegramstore.DocumentMessagePage{{Exhausted: true}}
	next := int64(100)
	f.storage.onList = func() {
		next++
		add(fmt.Sprintf("completed-%d.bin", next), next)
	}
	files, err := jobs.DiagnoseBrokenContent(ctx, f.pool, f.storage)
	if err != nil || len(files) != 1 || files[0].FileID != broken {
		t.Fatalf("DiagnoseBrokenContent() = %+v, %v; want only %s", files, err, broken)
	}

	// The cleanup worker: the files added so far are in its listing, the ones added during it are not.
	var listed []telegramstore.DocumentMessage
	for id := next; id > 100; id-- {
		listed = append(listed, telegramstore.DocumentMessage{ID: id, CreatedAt: time.Now()})
	}
	f.storage.pages[9001] = []telegramstore.DocumentMessagePage{{Messages: listed, Exhausted: true}}
	raw, err := recordedCleanup(t, f.pool, jobs.NewOrphanedTelegramPartsCleanupWorker(f.pool, f.policy, f.storage, 7*24*time.Hour), jobs.OrphanCleanupArgs{})
	if err != nil {
		t.Fatal(err)
	}
	var output jobs.OrphanCleanupOutput
	if err := json.Unmarshal(raw, &output); err != nil {
		t.Fatal(err)
	}
	if output.BrokenTotal != 1 {
		t.Fatalf("cleanup worker counts %d broken files, want 1", output.BrokenTotal)
	}
}

// Three of 1,000 files are lost. Only their owner gets the names, and the sweep lists only one page more.
func TestSweepListsBrokenFilesForTheirOwnerOnly(t *testing.T) {
	f := newCleanupFixture(t)
	ctx := context.Background()
	files := catalog.NewService(f.pool, nil)
	const count = 1000
	var folder uuid.UUID
	if err := f.pool.QueryRow(ctx, `INSERT INTO files(id,user_id,name,kind,status,mod_time) VALUES(gen_random_uuid(),1001,'Films','folder','active',now()) RETURNING id`).Scan(&folder); err != nil {
		t.Fatal(err)
	}
	add := func(user, channel, message int64, parent *uuid.UUID) {
		t.Helper()
		if _, err := f.pool.Exec(ctx, `WITH f AS (INSERT INTO files(id,user_id,parent_id,name,kind,size,status,mod_time) VALUES(gen_random_uuid(),$1,$2,$3,'file',5,'active',now()) RETURNING id)
INSERT INTO file_parts(file_id,part_no,channel_id,message_id) SELECT id,1,$4,$5 FROM f`, user, parent, fmt.Sprintf("film-%d", message), channel, message); err != nil {
			t.Fatal(err)
		}
	}
	for message := int64(1); message <= count; message++ {
		add(1001, 9001, message, &folder)
	}
	add(1002, 9002, 5000, nil)
	sweep := func(missing ...int64) (names []string, calls int, output string) {
		t.Helper()
		var pages []telegramstore.DocumentMessagePage
		for first := int64(count); first > 0; first -= 100 {
			page := telegramstore.DocumentMessagePage{BeforeID: first - 99, Exhausted: first == 100}
			for id := first; id > first-100; id-- {
				if !slices.Contains(missing, id) {
					page.Messages = append(page.Messages, telegramstore.DocumentMessage{ID: id, CreatedAt: time.Now()})
				}
			}
			pages = append(pages, page)
		}
		f.storage.pages[9001] = pages
		f.storage.pages[9002] = []telegramstore.DocumentMessagePage{{Messages: []telegramstore.DocumentMessage{{ID: 5000, CreatedAt: time.Now()}}, Exhausted: true}}
		before := len(f.storage.requests)
		raw, err := recordedCleanup(t, f.pool, jobs.NewOrphanedTelegramPartsCleanupWorker(f.pool, f.policy, f.storage, 7*24*time.Hour), jobs.OrphanCleanupArgs{})
		if err != nil {
			t.Fatal(err)
		}
		return brokenNames(t, files, 1001), len(f.storage.requests) - before, string(raw)
	}
	none, calls, _ := sweep()
	if len(none) != 0 {
		t.Fatalf("broken files without a loss: %v", none)
	}
	want := []string{"/Films/film-17", "/Films/film-500", "/Films/film-999"}
	if names, _, _ := sweep(17, 500, 999); len(names) != 0 {
		t.Fatalf("one answer of Telegram put %v on the list", names)
	}
	if names, _, _ := sweep(17, 500, 999); len(names) != 0 {
		t.Fatalf("a second answer right after the first put %v on the list", names)
	}
	ageMarks(t, f)
	names, callsWithLoss, output := sweep(17, 500, 999)
	if !slices.Equal(names, want) || callsWithLoss != calls+1 {
		t.Fatalf("broken files = %v with %d listing calls, want %v with %d", names, callsWithLoss, want, calls+1)
	}
	if strings.Contains(output, "film-") {
		t.Fatalf("the job output names files: %s", output)
	}
	if other := brokenNames(t, files, 1002); len(other) != 0 {
		t.Fatalf("another user sees %v", other)
	}

	// Failed reads add a file as well, for its owner.
	for range 2 {
		if err := files.MarkPartLost(ctx, 9002, 5000, true); err != nil {
			t.Fatal(err)
		}
		if other := brokenNames(t, files, 1002); len(other) != 0 {
			t.Fatalf("after two failed reads at the same time = %v", other)
		}
	}
	ageMarks(t, f)
	if err := files.MarkPartLost(ctx, 9002, 5000, true); err != nil {
		t.Fatal(err)
	}
	if other := brokenNames(t, files, 1002); !slices.Equal(other, []string{"/film-5000"}) {
		t.Fatalf("after a failed read = %v", other)
	}
	if _, _, _ = sweep(17, 500, 999); len(brokenNames(t, files, 1002)) != 0 {
		t.Fatal("the sweep found the message but kept the file on the list")
	}

	// 17 goes to the trash, 500 gets new content, the message of 999 is there again.
	for _, change := range []string{
		`UPDATE files SET status='trashed', deleted_at=now() WHERE name='film-17'`,
		`WITH old AS (DELETE FROM file_parts WHERE message_id=500 RETURNING file_id) INSERT INTO file_parts(file_id,part_no,channel_id,message_id) SELECT file_id,2,9001,501000 FROM old`,
	} {
		if _, err := f.pool.Exec(ctx, change); err != nil {
			t.Fatal(err)
		}
	}
	if names := brokenNames(t, files, 1001); !slices.Equal(names, want[2:]) {
		t.Fatalf("after trash and replacement = %v, want %v", names, want[2:])
	}
	if _, err := f.pool.Exec(ctx, `DELETE FROM file_parts WHERE message_id=501000`); err != nil {
		t.Fatal(err)
	}
	if names, _, _ := sweep(17, 500); len(names) != 0 {
		t.Fatalf("after the repair = %v", names)
	}
}

func TestSweepAsksBeforeItMarksAndLeavesAnUnreadableChannelAlone(t *testing.T) {
	f := newCleanupFixture(t)
	ctx := context.Background()
	files := catalog.NewService(f.pool, nil)
	for _, numbers := range [][2]int{{1, 500}, {501, 1000}, {1001, 1001}} { // a transaction may write 512 events
		if _, err := f.pool.Exec(ctx, `WITH f AS (INSERT INTO files(id,user_id,name,kind,size,status,mod_time) SELECT gen_random_uuid(),1001,'film-'||n,'file',5,'active',now() FROM generate_series($1::int,$2::int) n RETURNING id,name)
INSERT INTO file_parts(file_id,part_no,channel_id,message_id) SELECT id,1,9001,substr(name,6)::bigint FROM f`, numbers[0], numbers[1]); err != nil {
			t.Fatal(err)
		}
	}
	sweep := func(listed func(int64) bool) (health string, asked int) {
		t.Helper()
		f.storage.asked = nil
		var pages []telegramstore.DocumentMessagePage
		for first := int64(1100); first > 0; first -= 100 {
			page := telegramstore.DocumentMessagePage{BeforeID: first - 99, Exhausted: first == 100}
			for id := first; id > first-100; id-- {
				if id <= 1001 && listed(id) {
					page.Messages = append(page.Messages, telegramstore.DocumentMessage{ID: id, CreatedAt: time.Now()})
				}
			}
			pages = append(pages, page)
		}
		f.storage.pages[9001] = pages
		if _, err := recordedCleanup(t, f.pool, jobs.NewOrphanedTelegramPartsCleanupWorker(f.pool, f.policy, f.storage, 7*24*time.Hour), jobs.OrphanCleanupArgs{}); err != nil {
			t.Fatal(err)
		}
		if err := f.pool.QueryRow(ctx, `SELECT health FROM channels WHERE channel_id=9001`).Scan(&health); err != nil {
			t.Fatal(err)
		}
		return health, len(f.storage.asked)
	}

	f.storage.withheld = []int64{700}
	if health, _ := sweep(func(id int64) bool { return id != 17 && id != 700 }); health != "unknown" {
		t.Fatalf("health %q, want unknown", health)
	}
	ageMarks(t, f)
	if health, asked := sweep(func(id int64) bool { return id != 17 && id != 700 }); health != "unknown" || asked != 2 {
		t.Fatalf("health %q, %d messages asked for, want unknown and 2", health, asked)
	}
	if names := brokenNames(t, files, 1001); !slices.Equal(names, []string{"/film-17"}) {
		t.Fatalf("broken files = %v, want only the one that Telegram confirmed", names)
	}
	if health, asked := sweep(func(int64) bool { return false }); health != "degraded" || asked != 0 {
		t.Fatalf("empty listing: health %q, %d messages asked for, want degraded and 0", health, asked)
	}
	if names := brokenNames(t, files, 1001); !slices.Equal(names, []string{"/film-17"}) {
		t.Fatalf("an unreadable channel changed the list: %v", names)
	}
	if health, _ := sweep(func(int64) bool { return true }); health != "healthy" {
		t.Fatalf("health of the readable channel = %q", health)
	}
	if names := brokenNames(t, files, 1001); len(names) != 0 {
		t.Fatalf("broken files after a complete listing = %v", names)
	}
}

type noVerifier struct{ bots.Verifier }

// Between the sweeps, the job of the bots asks for exactly the marked messages.
func TestBotHealthAsksAgainForLostParts(t *testing.T) {
	f := newCleanupFixture(t)
	ctx := context.Background()
	files := catalog.NewService(f.pool, nil)
	if _, err := f.pool.Exec(ctx, `WITH f AS (INSERT INTO files(id,user_id,name,kind,size,status,mod_time) SELECT gen_random_uuid(),1001,'film-'||n,'file',5,'active',now() FROM generate_series(1,4) n RETURNING id,name)
INSERT INTO file_parts(file_id,part_no,channel_id,message_id) SELECT id,1,9001,right(name,1)::bigint FROM f`); err != nil {
		t.Fatal(err)
	}
	cipher, err := secureblob.New("AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA")
	if err != nil {
		t.Fatal(err)
	}
	service, err := bots.NewService(f.pool, cipher, noVerifier{})
	if err != nil {
		t.Fatal(err)
	}
	check := func(want []int64) {
		t.Helper()
		f.storage.asked = nil
		if err := jobs.NewBotHealthWorker(f.pool, service, f.storage, nil).Work(ctx, nil); err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(f.storage.asked, want) {
			t.Fatalf("asked for %v, want %v", f.storage.asked, want)
		}
	}
	check(nil)
	for _, message := range []int64{1, 2, 3} {
		if err := files.MarkPartLost(ctx, 9001, message, true); err != nil {
			t.Fatal(err)
		}
	}
	f.storage.withheld = []int64{2, 4}
	check([]int64{1, 2, 3})
	if names := brokenNames(t, files, 1001); len(names) != 0 {
		t.Fatalf("broken files within the hour = %v", names)
	}
	ageMarks(t, f)
	f.storage.dark = true
	check([]int64{1, 3}) // 2 was there again
	if names := brokenNames(t, files, 1001); len(names) != 0 {
		t.Fatalf("a channel that shows nothing confirmed the loss of %v", names)
	}
	f.storage.dark = false
	check([]int64{1, 3})
	if names := brokenNames(t, files, 1001); !slices.Equal(names, []string{"/film-1", "/film-3"}) {
		t.Fatalf("broken files after the second loss = %v", names)
	}
	f.storage.withheld = []int64{1, 2, 4}
	check([]int64{1, 3})
	if names := brokenNames(t, files, 1001); !slices.Equal(names, []string{"/film-3"}) {
		t.Fatalf("broken files after 1 came back = %v", names)
	}
	f.storage.withheld = []int64{1, 2, 3, 4}
	if _, err := f.pool.Exec(ctx, `UPDATE channels SET health='degraded' WHERE channel_id=9001`); err != nil {
		t.Fatal(err)
	}
	check(nil)
}

type blockAnswer struct {
	reads bool
	asked []int64
}

func (b *blockAnswer) BlockReads(_ context.Context, _ int64, _ uuid.UUID, partNo int32, offset int64) (bool, error) {
	b.asked = append(b.asked, int64(partNo), offset)
	return b.reads, nil
}

// The message of a damaged part exists, so no answer about the message may take the file off the list.
func TestDamagedFileStaysOnTheListUntilItsBlockReads(t *testing.T) {
	ctx := context.Background()
	f := newCleanupFixture(t)
	files := catalog.NewService(f.pool, nil)
	cipher, err := secureblob.New("AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA")
	if err != nil {
		t.Fatal(err)
	}
	service, err := bots.NewService(f.pool, cipher, noVerifier{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.pool.Exec(ctx, `WITH f AS (INSERT INTO files(id,user_id,name,kind,size,status,mod_time) VALUES (gen_random_uuid(),1001,'film-2','file',300000,'active',now()) RETURNING id)
INSERT INTO file_parts(file_id,part_no,channel_id,message_id,plain_size,stored_size) SELECT id,n,9001,n,n*100000,n*100000+64 FROM f, generate_series(1,2) n`); err != nil {
		t.Fatal(err)
	}
	damaged := func(want int64) {
		t.Helper()
		broken, total, err := files.BrokenFiles(ctx, 1001)
		if err != nil || total != 1 || broken[0].Name != "film-2" || broken[0].DamagedAt != want || broken[0].MissingParts != 0 {
			t.Fatalf("broken files = %+v, %v, want film-2 damaged at %d", broken, err, want)
		}
		if lost, err := files.LostFiles(ctx, 1001); err != nil || lost.Files != 1 || lost.LastName != "film-2" {
			t.Fatalf("summary = %+v, %v", lost, err)
		}
	}
	for _, step := range []struct{ offset, want int64 }{{131072, 231072}, {65536, 165536}, {131072, 165536}} {
		if err := files.MarkPartDamaged(ctx, 9001, 2, step.offset); err != nil {
			t.Fatal(err)
		}
		damaged(step.want)
	}
	for _, lost := range []bool{false, true} {
		if err := files.MarkPartLost(ctx, 9001, 2, lost); err != nil {
			t.Fatal(err)
		}
		damaged(165536)
	}
	blocks := &blockAnswer{}
	worker := jobs.NewBotHealthWorker(f.pool, service, f.storage, blocks)
	if err := worker.Work(ctx, nil); err != nil {
		t.Fatal(err)
	}
	damaged(165536)
	if len(f.storage.asked) != 0 || !slices.Equal(blocks.asked, []int64{2, 65536}) {
		t.Fatalf("asked for messages %v and blocks %v", f.storage.asked, blocks.asked)
	}
	blocks.reads = true
	if err := worker.Work(ctx, nil); err != nil {
		t.Fatal(err)
	}
	if names := brokenNames(t, files, 1001); len(names) != 0 {
		t.Fatalf("broken files after the block read = %v", names)
	}

	if err := files.MarkPartDamaged(ctx, 9001, 2, 65536); err != nil {
		t.Fatal(err)
	}
	damaged(165536)
	// Version 1.0.4 takes the mark back without the offset. The message is lost afterwards.
	if _, err := f.pool.Exec(ctx, `UPDATE file_parts SET lost_at=NULL, lost_confirmed=false WHERE message_id=2`); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := files.MarkPartLost(ctx, 9001, 2, true); err != nil {
			t.Fatal(err)
		}
		if _, err := f.pool.Exec(ctx, `UPDATE file_parts SET lost_at=lost_at - interval '2 hours' WHERE message_id=2`); err != nil {
			t.Fatal(err)
		}
	}
	if broken, _, err := files.BrokenFiles(ctx, 1001); err != nil || len(broken) != 1 || broken[0].MissingParts != 1 || broken[0].DamagedAt != -1 {
		t.Fatalf("broken files after the loss = %+v, %v, want one missing part", broken, err)
	}
}

func ageMarks(t *testing.T, f *cleanupFixture) {
	t.Helper()
	if _, err := f.pool.Exec(context.Background(), `UPDATE file_parts SET lost_at=lost_at-interval '1 hour' WHERE lost_at IS NOT NULL`); err != nil {
		t.Fatal(err)
	}
}

func brokenNames(t *testing.T, files *catalog.Service, user int64) []string {
	t.Helper()
	broken, total, err := files.BrokenFiles(context.Background(), user)
	if err != nil || total != int64(len(broken)) {
		t.Fatalf("BrokenFiles(%d) = %d of %d, %v", user, len(broken), total, err)
	}
	var names []string
	for _, file := range broken {
		names = append(names, path.Join(file.ParentPath, file.Name))
	}
	slices.Sort(names)
	return names
}

func TestOrphanCleanupDeletesOnlyExpiredUnreferencedDocuments(t *testing.T) {
	// Age and absence alone never authorize the historical orphan expectation.
	f := newCleanupFixture(t)
	f.owned(t, 1001, 9001, 10, true)
	for _, id := range []int64{11, 12} {
		if err := f.storage.Seed(fixture.Message{UserID: 1001, ChannelID: 9001, MessageID: id, Bytes: []byte(fmt.Sprint(id)), Preserve: true}); err != nil {
			t.Fatal(err)
		}
	}
	f.storage.pages[9001] = []telegramstore.DocumentMessagePage{{Messages: []telegramstore.DocumentMessage{
		{ID: 12, CreatedAt: time.Unix(0, 0)}, {ID: 11, CreatedAt: time.Now()}, {ID: 10, CreatedAt: time.Unix(0, 0)},
	}, Exhausted: true}}
	worker := jobs.NewOrphanedTelegramPartsCleanupWorker(f.pool, f.policy, f.storage, 7*24*time.Hour)
	if worker.Timeout(nil) != 4*time.Hour {
		t.Fatal("changed maintenance timeout")
	}
	if err := worker.Work(context.Background(), &river.Job[jobs.OrphanCleanupArgs]{}); err != nil {
		t.Fatal(err)
	}
	cleanupDeleted(t, f.storage, "1001/9001/10")
}

func TestB2MixedChannelOwnership(t *testing.T) {
	for _, shape := range []string{"empty", "singleton", "duplicates", "multipage", "nonadvancing", "partial_failure"} {
		t.Run(shape, func(t *testing.T) {
			f := newCleanupFixture(t)
			ctx := context.Background()
			eligible, _ := f.owned(t, 1001, 9001, 10, true)
			_, _ = f.owned(t, 1001, 9001, 20, false)
			protected, _ := f.owned(t, 1001, 9001, 30, true)
			if _, err := f.pool.Exec(ctx, "INSERT INTO channels(channel_id,user_id,name) VALUES(9001,1002,'shared fixture')"); err != nil {
				t.Fatal(err)
			}
			_, _ = f.owned(t, 1002, 9001, 40, true)
			// The shared registration ends before scanning, leaving a foreign receipt in owner 1001's listing.
			if _, err := f.pool.Exec(ctx, "DELETE FROM channels WHERE channel_id=9001 AND user_id=1002"); err != nil {
				t.Fatal(err)
			}
			recent, _ := f.owned(t, 1001, 9001, 60, true)
			alias := uuid.New()
			if _, err := f.pool.Exec(ctx, `WITH f AS (
 INSERT INTO files(id,user_id,name,kind,size,status,mod_time,deleted_at)
 SELECT $1,1002,'all-owner terminal alias','file',expected_size,'deletion_pending',now(),now()
 FROM upload_sessions WHERE id=$2 RETURNING id,size)
 INSERT INTO file_parts(file_id,part_no,channel_id,message_id,plain_size,stored_size)
 SELECT id,1,9001,30,size,size FROM f`, alias, protected); err != nil {
				t.Fatal(err)
			}
			if err := f.storage.Seed(fixture.Message{UserID: 1002, ChannelID: 9001, MessageID: 50, Bytes: []byte("foreign unknown exact bytes"), Preserve: true}); err != nil {
				t.Fatal(err)
			}
			missing := uuid.New()
			if _, err := f.pool.Exec(ctx, "INSERT INTO files(id,user_id,name,kind,size,mod_time) VALUES($1,1001,'private broken file','file',5,now());", missing); err != nil {
				t.Fatal(err)
			}
			if _, err := f.pool.Exec(ctx, "INSERT INTO file_parts(file_id,part_no,channel_id,message_id) VALUES($1,1,9001,99)", missing); err != nil {
				t.Fatal(err)
			}
			old := time.Unix(0, 0)
			messages := []telegramstore.DocumentMessage{{ID: 60, CreatedAt: time.Now()}, {ID: 50, CreatedAt: old}, {ID: 40, CreatedAt: old}, {ID: 30, CreatedAt: old}, {ID: 20, CreatedAt: old}, {ID: 10, CreatedAt: old}}
			switch shape {
			case "empty":
				f.storage.pages[9001] = []telegramstore.DocumentMessagePage{{Exhausted: true}}
			case "singleton":
				f.storage.pages[9001] = []telegramstore.DocumentMessagePage{{Messages: messages[5:], Exhausted: true}}
			case "duplicates":
				f.storage.pages[9001] = []telegramstore.DocumentMessagePage{{Messages: messages, BeforeID: 10}, {Messages: messages[5:], Exhausted: true}}
			case "multipage":
				f.storage.pages[9001] = []telegramstore.DocumentMessagePage{{Messages: messages[:3], BeforeID: 40}, {Messages: messages[3:], BeforeID: 10}, {Exhausted: true}}
			case "nonadvancing":
				f.storage.pages[9001] = []telegramstore.DocumentMessagePage{{Messages: messages, BeforeID: 10}, {BeforeID: 10}}
			case "partial_failure":
				f.storage.pages[9001] = []telegramstore.DocumentMessagePage{{Messages: messages, Exhausted: true}}
				f.owned(t, 1002, 9002, 70, true)
				f.storage.pages[9002] = []telegramstore.DocumentMessagePage{{Messages: []telegramstore.DocumentMessage{{ID: 70, CreatedAt: old}}, Exhausted: true}}
				f.storage.fail[9002] = errors.New("synthetic channel permission denied")
			}
			retained := []uuid.UUID{protected, recent, alias}
			before := cleanupSnapshot(t, f.pool, retained)
			var protectedBytes = make(map[int64][]byte)
			for _, id := range []int64{20, 30, 40, 50, 60} {
				body, ok := f.storage.Bytes(9001, id)
				if !ok {
					t.Fatal("missing initial bytes")
				}
				protectedBytes[id] = body
			}
			for pass := range 2 {
				start := len(f.storage.requests)
				raw, err := recordedCleanup(t, f.pool, jobs.NewOrphanedTelegramPartsCleanupWorker(f.pool, f.policy, f.storage, 24*time.Hour), jobs.OrphanCleanupArgs{})
				var report jobs.OrphanCleanupOutput
				if e := json.Unmarshal(raw, &report); e != nil {
					t.Fatal(e)
				}
				if report.Incomplete != (err != nil) || len(raw) > 16<<20 {
					t.Fatalf("false or unbounded report=%s", raw)
				}
				for _, secret := range []string{"private broken file", missing.String(), "messageIds", "missingMessageIds", "channelId"} {
					if bytes.Contains(raw, []byte(secret)) {
						t.Fatalf("global output leaked private diagnosis: %s", raw)
					}
				}
				if shape != "empty" && report.Deleted != 1-pass {
					t.Fatalf("false acknowledged count=%s", raw)
				}
				if shape != "nonadvancing" && (!report.BrokenTruncated || report.BrokenTotal != 1 || len(report.BrokenFiles) != 0) {
					t.Fatalf("broken diagnostics lost or leaked=%s", raw)
				}
				if shape == "partial_failure" && (report.FailedChannels != 1 || report.Ownership.Failed != 1 || report.Ownership.Unknown != 1 || report.Ownership.Foreign != 1 || report.Ownership.Protected != 2) {
					t.Fatalf("partial ownership report=%s", raw)
				}
				if (shape == "nonadvancing" || shape == "partial_failure") != (err != nil) {
					t.Fatalf("shape=%s error=%v", shape, err)
				}
				if shape == "partial_failure" && !errors.Is(err, f.storage.fail[9002]) {
					t.Fatalf("lost primary channel error: %v", err)
				}
				limit := map[string]int{"empty": 4, "singleton": 4, "duplicates": 5, "multipage": 6, "nonadvancing": 4, "partial_failure": 4}[shape]
				if got := len(f.storage.requests) - start; got != limit {
					t.Fatalf("pass%d listing calls=%d want%d", pass, got, limit)
				}
				for _, request := range f.storage.requests[start:] {
					if request.Limit != 100 {
						t.Fatalf("unbounded listing: %+v", request)
					}
				}
				for id, body := range protectedBytes {
					assertCleanupBytes(t, f.storage, 9001, id, body)
				}
				if got := cleanupSnapshot(t, f.pool, retained); got != before {
					t.Fatal("scan changed protected/recent evidence")
				}
				if _, err := f.pool.Exec(ctx, "UPDATE remote_write_receipts SET next_attempt_at=clock_timestamp()-interval '1 second' WHERE cleanup_code='remote_delete_failed'"); err != nil {
					t.Fatal(err)
				}
			}
			if shape == "empty" {
				cleanupDeleted(t, f.storage)
			} else {
				cleanupDeleted(t, f.storage, "1001/9001/10")
			}
			var parts int
			if err := f.pool.QueryRow(ctx, "SELECT count(*) FROM upload_parts WHERE upload_id=$1", eligible).Scan(&parts); err != nil || parts != 1 {
				t.Fatalf("orphan scan stole target SQL finalization: %d %v", parts, err)
			}
		})
	}
}

func TestB2ChannelAuthorization(t *testing.T) {
	for _, failure := range []error{telegramstore.ErrInvalidChannel, errors.New("synthetic authentication failed"), errors.New("synthetic permission denied")} {
		t.Run(failure.Error(), func(t *testing.T) {
			f := newCleanupFixture(t)
			ctx := context.Background()
			id, receipt := f.owned(t, 1001, 9001, 80, true)
			f.owned(t, 1003, 9003, 81, true)
			body, _ := f.storage.Bytes(9001, 80)
			f.storage.pages[9001] = []telegramstore.DocumentMessagePage{{Messages: []telegramstore.DocumentMessage{{ID: 80, CreatedAt: time.Unix(0, 0)}}, Exhausted: true}}
			f.storage.pages[9003] = []telegramstore.DocumentMessagePage{{Messages: []telegramstore.DocumentMessage{{ID: 81, CreatedAt: time.Unix(0, 0)}}, Exhausted: true}}
			f.storage.fail[9001] = failure
			worker := jobs.NewOrphanedTelegramPartsCleanupWorker(f.pool, f.policy, f.storage, 0)
			if err := worker.Work(ctx, &river.Job[jobs.OrphanCleanupArgs]{}); !errors.Is(err, failure) {
				t.Fatalf("channel failure became absence: %v", err)
			}
			assertCleanupBytes(t, f.storage, 9001, 80, body)
			var state string
			var count, attempts int
			if err := f.pool.QueryRow(ctx, "SELECT state,attempts,(SELECT count(*) FROM upload_parts WHERE upload_id=$2) FROM remote_write_receipts WHERE id=$1", receipt, id).Scan(&state, &attempts, &count); err != nil {
				t.Fatal(err)
			}
			if state != "cleanup_pending" || attempts != 1 || count != 1 {
				t.Fatalf("failed evidence=%s/%d/%d", state, attempts, count)
			}
			before := cleanupSnapshot(t, f.pool, []uuid.UUID{id})
			raw, err := json.Marshal([]map[string]any{{"user_id": int64(1001), "upload_id": id, "part_no": 1, "channel_id": int64(9001), "message_id": int64(80)}})
			if err != nil {
				t.Fatal(err)
			}
			if n, err := sqlcgen.New(f.pool).DeleteUploadPartsForCleanup(ctx, raw); err != nil || n != 0 {
				t.Fatalf("direct failed ACK erased target: %d %v", n, err)
			}
			if after := cleanupSnapshot(t, f.pool, []uuid.UUID{id}); after != before {
				t.Fatal("failed direct ACK changed exact evidence")
			}
			cleanupDeleted(t, f.storage, "1003/9003/81")
		})
	}
	t.Run("wrong_actor_and_listing_failure", func(t *testing.T) {
		f := newCleanupFixture(t)
		ctx := context.Background()
		if _, err := f.pool.Exec(ctx, "INSERT INTO channels(channel_id,user_id,name) VALUES(9001,1002,'shared fixture')"); err != nil {
			t.Fatal(err)
		}
		id, _ := f.owned(t, 1002, 9001, 90, true)
		if _, err := f.pool.Exec(ctx, "DELETE FROM channels WHERE channel_id=9001 AND user_id=1002"); err != nil {
			t.Fatal(err)
		}
		before := cleanupSnapshot(t, f.pool, []uuid.UUID{id})
		result, err := f.policy.CleanupMessagesWithinBudget(ctx, 1001, 9001, []int64{90})
		if err != nil || result.Foreign != 1 || result.Deleted != 0 {
			t.Fatalf("wrong actor result=%+v %v", result, err)
		}
		if after := cleanupSnapshot(t, f.pool, []uuid.UUID{id}); after != before {
			t.Fatal("wrong actor changed foreign evidence")
		}
		f.storage.listError[9001] = telegramstore.ErrInvalidChannel
		if err = jobs.NewOrphanedTelegramPartsCleanupWorker(f.pool, f.policy, f.storage, 0).Work(ctx, &river.Job[jobs.OrphanCleanupArgs]{}); !errors.Is(err, telegramstore.ErrInvalidChannel) {
			t.Fatalf("listing absence lie=%v", err)
		}
		cleanupDeleted(t, f.storage)
	})
	t.Run("ack_failure_retains_exact_target", func(t *testing.T) {
		f := newCleanupFixture(t)
		ctx := context.Background()
		id, receipt := f.owned(t, 1001, 9001, 91, true)
		if _, err := f.pool.Exec(ctx, "ALTER TABLE remote_write_receipts ADD CONSTRAINT cleanup_ack_fault CHECK(state<>'deleted')"); err != nil {
			t.Fatal(err)
		}
		if err := f.run(t); err == nil {
			t.Fatal("ACK failure reported success")
		}
		var count int
		if err := f.pool.QueryRow(ctx, "SELECT count(*) FROM upload_parts WHERE upload_id=$1", id).Scan(&count); err != nil || count != 1 {
			t.Fatalf("failed ACK erased target: %d %v", count, err)
		}
		if _, err := f.pool.Exec(ctx, "ALTER TABLE remote_write_receipts DROP CONSTRAINT cleanup_ack_fault"); err != nil {
			t.Fatal(err)
		}
		if _, err := f.pool.Exec(ctx, "UPDATE remote_write_receipts SET next_attempt_at=clock_timestamp()-interval '1 second' WHERE id=$1", receipt); err != nil {
			t.Fatal(err)
		}
		if err := f.run(t); err != nil {
			t.Fatal(err)
		}
		if err := f.pool.QueryRow(ctx, "SELECT count(*) FROM upload_parts WHERE upload_id=$1", id).Scan(&count); err != nil || count != 0 {
			t.Fatalf("exact ACK recovery failed: %d %v", count, err)
		}
		cleanupDeleted(t, f.storage, "1001/9001/91")
	})
	t.Run("all_owner_all_state_reference_veto", func(t *testing.T) {
		for _, kind := range []string{"open", "aborted", "expired", "completed", "active", "trashed", "deletion_pending"} {
			t.Run(kind, func(t *testing.T) {
				f := newCleanupFixture(t)
				ctx := context.Background()
				target, receipt := f.owned(t, 1001, 9001, 92, false)
				f.owned(t, 1003, 9003, 93, true)
				alias := uuid.New()
				retained := []uuid.UUID{target, alias}
				body, _ := f.storage.Bytes(9001, 92)
				switch kind {
				case "open", "aborted", "expired", "completed":
					file, err := f.uploads.Complete(ctx, uploads.CompleteInput{UserID: 1001, UploadID: target, Size: int64(len(body))})
					if err != nil {
						t.Fatal(err)
					}
					fileID := uuid.UUID(file.ID.Bytes)
					retained = append(retained, fileID)
					if _, err = f.pool.Exec(ctx, "UPDATE files SET status='deletion_pending',deleted_at=now() WHERE id=$1", fileID); err != nil {
						t.Fatal(err)
					}
					if _, err = f.pool.Exec(ctx, `WITH completed_file AS (
 INSERT INTO files(id,user_id,name,kind,size,mod_time)
 SELECT $1,1002,'independent completed result','file',$3,now() WHERE $2::upload_state='completed' RETURNING id)
 INSERT INTO upload_sessions(id,user_id,name,expected_size,mod_time,part_size,state,expires_at,completed_at,file_id)
 VALUES($1,1002,'independent upload reference',$3,now(),16777216,$2::upload_state,now()+interval '1 day',
 CASE WHEN $2::upload_state='completed' THEN now() END,(SELECT id FROM completed_file))`, alias, kind, int64(len(body))); err != nil {
						t.Fatal(err)
					}
					if _, err = f.pool.Exec(ctx, "INSERT INTO upload_parts(upload_id,part_no,channel_id,message_id,plain_size,stored_size,state) VALUES($1,1,9001,92,$2,$2,'stored')", alias, int64(len(body))); err != nil {
						t.Fatal(err)
					}
				default:
					if _, err := f.uploads.Abort(ctx, 1001, target); err != nil {
						t.Fatal(err)
					}
					if _, err := f.pool.Exec(ctx, `INSERT INTO files(id,user_id,name,kind,size,status,mod_time,deleted_at)
 VALUES($1,1002,'independent file reference','file',$3,$2::file_status,now(),
 CASE WHEN $2::file_status='active' THEN NULL ELSE now() END)`, alias, kind, int64(len(body))); err != nil {
						t.Fatal(err)
					}
					if _, err := f.pool.Exec(ctx, "INSERT INTO file_parts(file_id,part_no,channel_id,message_id,plain_size,stored_size) VALUES($1,1,9001,92,$2,$2)", alias, int64(len(body))); err != nil {
						t.Fatal(err)
					}
				}
				var eligible, referenced bool
				if err := f.pool.QueryRow(ctx, "SELECT origin_eligible,has_references FROM lifecycle_receipt_status WHERE id=$1", receipt).Scan(&eligible, &referenced); err != nil || !eligible || !referenced {
					t.Fatalf("reference veto fixture eligible=%t referenced=%t: %v", eligible, referenced, err)
				}
				before := cleanupSnapshot(t, f.pool, retained)
				f.storage.pages[9001] = []telegramstore.DocumentMessagePage{{Messages: []telegramstore.DocumentMessage{{ID: 92, CreatedAt: time.Unix(0, 0)}}, Exhausted: true}}
				f.storage.pages[9003] = []telegramstore.DocumentMessagePage{{Messages: []telegramstore.DocumentMessage{{ID: 93, CreatedAt: time.Unix(0, 0)}}, Exhausted: true}}
				for range 2 {
					if err := jobs.NewOrphanedTelegramPartsCleanupWorker(f.pool, f.policy, f.storage, 0).Work(ctx, &river.Job[jobs.OrphanCleanupArgs]{}); err != nil {
						t.Fatal(err)
					}
					if after := cleanupSnapshot(t, f.pool, retained); after != before {
						t.Fatal("independent reference or target evidence changed")
					}
					assertCleanupBytes(t, f.storage, 9001, 92, body)
				}
				cleanupDeleted(t, f.storage, "1003/9003/93")
			})
		}
	})
}
