//go:build integration

package jobs_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivertest"

	"github.com/tgdrive/teldrive/v2/internal/catalog"
	"github.com/tgdrive/teldrive/v2/internal/jobs"
	"github.com/tgdrive/teldrive/v2/internal/telegramstore"
)

func addAgedFile(t *testing.T, f *cleanupFixture, message int64, age time.Duration) {
	t.Helper()
	if _, err := f.pool.Exec(context.Background(), `WITH f AS (INSERT INTO files(id,user_id,name,kind,size,status,mod_time) VALUES(gen_random_uuid(),1001,'film-'||$1::bigint,'file',5,'active',now()) RETURNING id)
INSERT INTO file_parts(file_id,part_no,channel_id,message_id,created_at) SELECT id,1,9001,$1,now()-$2::interval FROM f`, message, age.String()); err != nil {
		t.Fatal(err)
	}
}

func TestLibraryCheckReportsAndDeletesNothing(t *testing.T) {
	f := newCleanupFixture(t)
	f.owned(t, 1001, 9001, 10, true) // the orphan clean-up may delete this one
	addAgedFile(t, f, 77, 0)
	addAgedFile(t, f, 78, 0)
	f.storage.pages[9001] = []telegramstore.DocumentMessagePage{{Messages: []telegramstore.DocumentMessage{
		{ID: 78, CreatedAt: time.Now()}, {ID: 10, CreatedAt: time.Unix(0, 0)},
	}, Exhausted: true}}
	raw, err := recordedCleanup(t, f.pool, jobs.NewLibraryCheckWorker(f.pool, f.storage), jobs.LibraryCheckArgs{UserID: 1001})
	if err != nil {
		t.Fatal(err)
	}
	var output jobs.LibraryCheckOutput
	if err := json.Unmarshal(raw, &output); err != nil {
		t.Fatal(err)
	}
	if output.CompletedAt == nil || output.Channels != 1 || output.ChannelsDone != 1 || output.Scanned != 2 || output.Lost != 1 || output.BrokenFiles != 1 || output.FailedChannels != 0 || output.Incomplete {
		t.Errorf("output = %s", raw)
	}
	if deletes := f.storage.Deletes(); len(deletes) != 0 {
		t.Errorf("the check deleted %+v", deletes)
	}
	ageMarks(t, f)
	if _, err := recordedCleanup(t, f.pool, jobs.NewLibraryCheckWorker(f.pool, f.storage), jobs.LibraryCheckArgs{UserID: 1001}); err != nil {
		t.Fatal(err)
	}
	if names := brokenNames(t, catalog.NewService(f.pool, nil), 1001); len(names) != 1 || names[0] != "/film-77" {
		t.Errorf("broken files after two checks = %v", names)
	}
}

func TestNewFilesCheckStartsWhereTheLastOneEnded(t *testing.T) {
	f := newCleanupFixture(t)
	addAgedFile(t, f, 77, 3*time.Hour)
	addAgedFile(t, f, 78, 20*time.Hour)
	addAgedFile(t, f, 79, 7*24*time.Hour+5*time.Hour)
	check := func() (output jobs.NewFilesCheckOutput) {
		t.Helper()
		raw, err := recordedCleanup(t, f.pool, jobs.NewNewFilesCheckWorker(f.pool, f.storage), jobs.NewFilesCheckArgs{})
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(raw, &output); err != nil {
			t.Fatal(err)
		}
		return output
	}
	f.storage.withheld = []int64{77, 78, 79}
	if output := check(); output.Checked != 3 || output.Lost != 0 {
		t.Errorf("without an earlier check: %+v", output)
	}
	if _, err := f.pool.Exec(context.Background(), `INSERT INTO river_job(kind,state,args,max_attempts,attempt,finalized_at,metadata)
		VALUES($1,'completed','{}',3,1,now()-interval '10 hours',jsonb_build_object('output',jsonb_build_object('until',now()-interval '10 hours')))`, jobs.NewFilesCheckKind); err != nil {
		t.Fatal(err)
	}
	if output := check(); output.Checked != 2 {
		t.Errorf("ten hours after a check: %+v", output)
	}
	// Cut off after it had asked for 78, the first of the three that was due.
	if _, err := f.pool.Exec(context.Background(), `INSERT INTO river_job(kind,state,args,max_attempts,attempt,metadata)
SELECT $1,'retryable','{}',3,1,jsonb_build_object('output',jsonb_build_object('until',now()-interval '5 hours',
 'unfinished',jsonb_build_object('1001/9001',jsonb_build_object('since',now()-interval '20 hours','at',created_at+interval '1 hour','after',message_id,'checked',1)))) FROM file_parts WHERE message_id=78`, jobs.NewFilesCheckKind); err != nil {
		t.Fatal(err)
	}
	// The job that asks is the newest one, and has no output yet.
	if _, err := f.pool.Exec(context.Background(), `INSERT INTO river_job(kind,state,args,max_attempts) VALUES($1,'available','{}',3)`, jobs.NewFilesCheckKind); err != nil {
		t.Fatal(err)
	}
	if output := check(); output.Checked != 2 || len(output.Unfinished) != 0 {
		t.Errorf("after a check that was cut off: %+v", output)
	}
}

type cutOffCheck struct {
	*jobs.NewFilesCheckWorker
	storage *cleanupStorage
}

func (w cutOffCheck) Work(ctx context.Context, job *river.Job[jobs.NewFilesCheckArgs]) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	w.storage.onList = cancel
	return w.NewFilesCheckWorker.Work(ctx, job)
}

func TestNewFilesCheckRecordsItsPlace(t *testing.T) {
	f := newCleanupFixture(t)
	addAgedFile(t, f, 77, 3*time.Hour)
	ctx := context.Background()

	// Nothing is shown, so the check looks at the listing, and the job ends there.
	raw, err := recordedCleanup(t, f.pool, cutOffCheck{jobs.NewNewFilesCheckWorker(f.pool, f.storage), f.storage}, jobs.NewFilesCheckArgs{})
	var output jobs.NewFilesCheckOutput
	if jsonErr := json.Unmarshal(raw, &output); jsonErr != nil || !errors.Is(err, context.Canceled) || output.Until.IsZero() || len(output.Unfinished) != 3 {
		t.Errorf("a job that is cut off records %s: %v, %v", raw, err, jsonErr)
	}
	for _, channel := range []string{"1001/9001", "1002/9002", "1003/9003"} { // the last two were not asked about yet
		if place := output.Unfinished[channel]; !place.Since.Equal(output.Until.Add(-8*24*time.Hour)) || !place.At.IsZero() || place.Checked != 0 {
			t.Errorf("channel %s goes on at %+v, want its start", channel, place)
		}
	}

	// Without the executor nothing is recorded at the end, only while the check works.
	f.storage.onList, f.storage.withheld = nil, []int64{77}
	client, err := river.NewClient(riverpgxv5.New(f.pool), &river.Config{SkipUnknownJobCheck: true})
	if err != nil {
		t.Fatal(err)
	}
	inserted, err := client.Insert(ctx, jobs.NewFilesCheckArgs{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	_ = jobs.NewNewFilesCheckWorker(f.pool, f.storage).Work(rivertest.WorkContext(ctx, client), &river.Job[jobs.NewFilesCheckArgs]{JobRow: inserted.Job})
	job, err := client.JobGet(ctx, inserted.Job.ID)
	if err != nil {
		t.Fatal(err)
	}
	output = jobs.NewFilesCheckOutput{}
	if err := json.Unmarshal(job.Output(), &output); err != nil || output.Unfinished["1001/9001"].Checked != 1 {
		t.Errorf("recorded while it works: %s, %v", job.Output(), err)
	}
}
