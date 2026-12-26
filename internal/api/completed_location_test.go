package api

import (
	"slices"
	"testing"

	"github.com/google/uuid"

	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/dbtypes"
	"github.com/tgdrive/teldrive/v2/internal/uploads"
)

func TestCompletedParentSegmentsBelongToTheReturnedFile(t *testing.T) {
	parent, other := dbtypes.UUID(uuid.New()), dbtypes.UUID(uuid.New())
	file := &sqlcgen.File{ParentID: parent, Generation: 1}
	receipt := func(current sqlcgen.File) *uploads.GuardedUpload {
		return &uploads.GuardedUpload{Receipt: &uploads.GuardedReceipt{File: &current, ParentSegments: []string{"B"}}}
	}
	for name, tc := range map[string]struct {
		upload *uploads.GuardedUpload
		want   []string
	}{
		"same location": {receipt(*file), []string{"B"}},
		"moved since":   {receipt(sqlcgen.File{ParentID: other, Generation: 2}), nil},
		"changed since": {receipt(sqlcgen.File{ParentID: parent, Generation: 2}), nil},
		"not read":      {nil, nil},
		"no receipt":    {&uploads.GuardedUpload{}, nil},
	} {
		if got := completedParentSegments(file, tc.upload); !slices.Equal(got, tc.want) {
			t.Errorf("%s: segments = %v, want %v", name, got, tc.want)
		}
	}
}
