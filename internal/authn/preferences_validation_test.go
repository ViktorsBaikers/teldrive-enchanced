package authn

import (
	"fmt"
	"testing"

	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
)

func TestDecodePreferencesClampsLegacyPartSize(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name  string
		value int64
		want  int64
	}{
		{name: "legacy 2 GiB", value: 2 << 30, want: preferencePartSizeMax},
		{name: "valid maximum", value: preferencePartSizeMax, want: preferencePartSizeMax},
		{name: "invalid step", value: preferencePartSizeStep + 1, want: defaultPreferences().Uploads.PreferredPartSize},
	} {
		t.Run(test.name, func(t *testing.T) {
			row := &sqlcgen.UserPreference{Preferences: []byte(`{"uploads":{"preferredPartSize":` + fmt.Sprint(test.value) + `}}`)}
			got, err := decodePreferences(row)
			if err != nil {
				t.Fatalf("decodePreferences() error = %v", err)
			}
			if got.Uploads.PreferredPartSize != test.want {
				t.Fatalf("PreferredPartSize = %d, want %d", got.Uploads.PreferredPartSize, test.want)
			}
		})
	}
}

func TestPreferencesUpdatePartSizeBoundary(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name  string
		value int64
		want  bool
	}{
		{name: "step minimum", value: preferencePartSizeStep, want: true},
		{name: "server maximum", value: preferencePartSizeMax, want: true},
		{name: "below minimum", value: preferencePartSizeStep - 1, want: false},
		{name: "above server maximum", value: preferencePartSizeMax + preferencePartSizeStep, want: false},
	} {
		t.Run(test.name, func(t *testing.T) {
			value := test.value
			if got := (PreferencesUpdate{UploadPartSize: &value}).valid(); got != test.want {
				t.Fatalf("valid() for %d = %t, want %t", test.value, got, test.want)
			}
		})
	}
}
