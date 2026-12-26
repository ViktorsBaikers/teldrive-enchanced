package backup

import (
	"errors"
	"fmt"
	"testing"
	"time"
)

func TestDueOncePerDayAndAgainAfterFailure(t *testing.T) {
	at := func(day, hour, minute int) time.Time { return time.Date(2026, 5, day, hour, minute, 0, 0, time.UTC) }
	for name, test := range map[string]struct {
		now, lastGood, last time.Time
		want                bool
	}{
		"first copy":                    {now: at(10, 1, 0), want: true},
		"before the time":               {now: at(10, 2, 59), lastGood: at(9, 3, 0), last: at(9, 3, 0)},
		"at the time":                   {now: at(10, 3, 0), lastGood: at(9, 3, 0), last: at(9, 3, 0), want: true},
		"done today":                    {now: at(10, 23, 0), lastGood: at(10, 3, 0), last: at(10, 3, 0)},
		"done by hand before the time":  {now: at(10, 3, 0), lastGood: at(10, 1, 0), last: at(10, 1, 0), want: true},
		"failed just now":               {now: at(10, 3, 30), lastGood: at(9, 3, 0), last: at(10, 3, 0)},
		"failed an hour ago":            {now: at(10, 4, 0), lastGood: at(9, 3, 0), last: at(10, 3, 0), want: true},
		"server was off at the time":    {now: at(12, 1, 0), lastGood: at(10, 3, 0), last: at(10, 3, 0), want: true},
		"failed by hand after good one": {now: at(10, 9, 0), lastGood: at(10, 3, 0), last: at(10, 5, 0)},
		"good one in the future":        {now: at(10, 9, 0), lastGood: at(20, 3, 0), last: at(10, 3, 0), want: true},
		"failed one in the future":      {now: at(10, 9, 0), lastGood: at(9, 3, 0), last: at(20, 3, 0), want: true},
	} {
		if got := due(test.now, 180, test.lastGood, test.last); got != test.want {
			t.Errorf("%s: due = %v", name, got)
		}
	}
}

func TestSettingsInputIsChecked(t *testing.T) {
	password := func(s string) *string { return &s }
	valid := SettingsInput{Host: " nas.local ", Port: 22, Username: "copy", Folder: "/srv/copies/", Password: password("long enough password")}
	if err := valid.normalize(); err != nil || valid.Host != "nas.local" || valid.Folder != "/srv/copies" {
		t.Fatalf("valid settings: %v %+v", err, valid)
	}
	for name, change := range map[string]func(*SettingsInput){
		"port":           func(in *SettingsInput) { in.Port = 0 },
		"time":           func(in *SettingsInput) { in.MinuteOfDay = 1440 },
		"scheme":         func(in *SettingsInput) { in.Host = "sftp://nas" },
		"host with user": func(in *SettingsInput) { in.Host = "me@nas" },
		"folder":         func(in *SettingsInput) { in.Folder = "/a\nb" },
		"user":           func(in *SettingsInput) { in.Username = "a\x00" },
		"short password": func(in *SettingsInput) { in.Password = password("short") },
		"empty password": func(in *SettingsInput) { in.Password = password("") },
	} {
		in := valid
		change(&in)
		if err := in.normalize(); !errors.Is(err, ErrInvalidSettings) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestErrorCodePrefersTheRootCause(t *testing.T) {
	for want, err := range map[string]error{
		"disk_full":       fmt.Errorf("write: %w", fmt.Errorf("%w: %w", ErrDiskFull, errors.New("x"))),
		"connection_lost": errors.Join(nil, fmt.Errorf("%w: %w", ErrConnectionLost, ErrFolder)),
		"failed":          errors.New("other"),
	} {
		if got := ErrorCode(err); got != want {
			t.Errorf("code of %v = %s, want %s", err, got, want)
		}
	}
}
