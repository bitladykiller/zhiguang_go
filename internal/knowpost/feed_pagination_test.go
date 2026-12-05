package knowpost

import (
	"context"
	"strings"
	"testing"

	"github.com/alicebob/miniredis/v2"
)

func TestFeedCursorValidation(t *testing.T) {
	for _, tc := range []struct {
		raw         string
		mine, valid bool
	}{
		{"", false, true},
		{"p:null:22:2", false, true},
		{"p:2000000000:18446744073709551615:2", false, true},
		{"m1:2000000000:3:2", true, true},
		{"m0:2000000000:3:2", true, true},
		{strings.Repeat("0", 81), false, false},
		{"p:1", false, false},
		{"p:1:0:2", false, false},
		{"p:1:4:1", false, false},
		{"p:-1:4:2", false, false},
		{"p:2147483648:4:2", false, false},
		{"p:no:4:2", false, false},
		{"m0:1:4:2", false, false},
		{"p:1:4:2", true, false},
		{"m0:null:4:2", true, false},
	} {
		_, err := parseFeedCursor(tc.raw, tc.mine)
		if (err == nil) != tc.valid {
			t.Errorf("cursor %q, mine=%v: got %v", tc.raw, tc.mine, err)
		}
	}
}

type windowRepo struct {
	mockRepo
	window feedWindow
	rows   []KnowPostFeedRow
	calls  int
	userID uint64
}

func (r *windowRepo) ListFeedPublic(_ context.Context, window feedWindow) ([]KnowPostFeedRow, error) {
	r.calls++
	r.window = window
	return r.rows, nil
}

func (r *windowRepo) ListMyPublished(_ context.Context, userID uint64, window feedWindow) ([]KnowPostFeedRow, error) {
	r.userID = userID
	return r.ListFeedPublic(context.Background(), window)
}

func TestFeedCursorAcrossPublicAndPersonalPages(t *testing.T) {
	ctx := context.Background()
	stamp := int64(1750000000)
	for _, mine := range []bool{false, true} {
		svc := newTestFeedService(t, miniredis.RunT(t))
		repo := &windowRepo{rows: []KnowPostFeedRow{
			{ID: 9, IsTop: true, PublishedUnix: &stamp, CreatedUnix: &stamp},
			{ID: 8, PublishedUnix: &stamp, CreatedUnix: &stamp},
		}}
		svc.repo = repo
		load := func(page int, cursor string) (*FeedPageResponse, error) {
			if mine {
				return svc.GetMyPublished(ctx, 42, page, 1, cursor)
			}
			return svc.GetPublicFeed(ctx, page, 1, nil, cursor)
		}
		for range 2 {
			page, err := load(1, "")
			if err != nil || !page.HasMore || page.NextCursor == "" || page.Items[0].ID != "9" {
				t.Fatalf("first page = %+v, err = %v", page, err)
			}
		}
		wantCalls := 1
		if mine {
			wantCalls = 2
		}
		if repo.calls != wantCalls || repo.window.limit != 2 || mine && repo.userID != 42 {
			t.Fatalf("calls = %d, query = %+v, user = %d", repo.calls, repo.window, repo.userID)
		}
		cursor := nextFeedCursor(repo.rows[0], 2, mine)
		repo.rows = repo.rows[1:]
		page, err := load(999, cursor)
		if err != nil || page.Page != 2 || page.HasMore || page.NextCursor != "" || page.Items[0].ID != "8" {
			t.Fatalf("continuation = %+v, err = %v", page, err)
		}
		if repo.window.offset != 0 || repo.window.before.id != 9 || repo.window.before.top != mine {
			t.Fatalf("cursor window = %+v", repo.window)
		}
		if _, err := load(3, ""); err != nil || repo.window.offset != 2 || repo.window.before.id != 0 {
			t.Fatalf("page-number window = %+v, err = %v", repo.window, err)
		}
		if _, err := load(100000, ""); err != nil || repo.window.offset != maxLegacyFeedPage-1 {
			t.Fatalf("legacy page cap = %+v, err = %v", repo.window, err)
		}
	}
}
