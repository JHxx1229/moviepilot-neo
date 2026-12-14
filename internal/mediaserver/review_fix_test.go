package mediaserver

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"
)

func TestReviewFix_DottedMediaDirsPreservedInDebouncerAndPlex(t *testing.T) {
	// 1. 大批量（>64 条）下，含小数点的剧集/电影目录名绝不能被折叠到库根 /media/TV 或 /media/Movies
	set := make(map[string]struct{}, 80)
	set["/media/TV/Mr. Robot (2015)"] = struct{}{}
	set["/media/Movies/Spider-Man 2.1 (2004)"] = struct{}{}
	set["/media/Movies/F.1 (2025)"] = struct{}{}
	for i := 1; i <= 70; i++ {
		set[fmt.Sprintf("/media/TV/Mr. Robot (2015)/Season 01/E%02d.strm", i)] = struct{}{}
	}
	got := compactRefreshPaths(set)
	hasMrRobot := false
	hasSpider := false
	hasF1 := false
	for _, p := range got {
		if p == "/media/TV" || p == "/media/Movies" {
			t.Fatalf("dotted folder incorrectly folded up to library root %q (got=%v)", p, got)
		}
		switch p {
		case "/media/TV/Mr. Robot (2015)":
			hasMrRobot = true
		case "/media/Movies/Spider-Man 2.1 (2004)":
			hasSpider = true
		case "/media/Movies/F.1 (2025)":
			hasF1 = true
		}
	}
	if !hasMrRobot || !hasSpider || !hasF1 {
		t.Fatalf("expected all dotted folders preserved, got=%v", got)
	}

	// 2. Plex MatchLongestPrefixSection 对带点号目录保持原目录不二次上折，对 .strm/.mkv 文件折叠到父目录
	secs := []PlexSection{
		{Key: "1", Title: "TV", Type: "show", Locations: []string{"/media/TV"}},
	}
	_, dirFolder, ok := MatchLongestPrefixSection("/media/TV/Mr. Robot (2015)", secs)
	if !ok || dirFolder != "/media/TV/Mr. Robot (2015)" {
		t.Fatalf("Plex dotted dir folded unexpectedly: ok=%v dir=%q", ok, dirFolder)
	}
	_, dirFile, ok := MatchLongestPrefixSection("/media/TV/Mr. Robot (2015)/S01E01.strm", secs)
	if !ok || dirFile != "/media/TV/Mr. Robot (2015)" {
		t.Fatalf("Plex .strm file should fold to parent dir: ok=%v dir=%q", ok, dirFile)
	}
}

func TestReviewFix_DebouncerCloseAwaitsInFlightFlush(t *testing.T) {
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	var finished atomic.Bool

	d := NewRefreshDebouncer(20*time.Millisecond, func(_ context.Context, _ string, _ []string) error {
		select {
		case entered <- struct{}{}:
		default:
		}
		<-release
		finished.Store(true)
		return nil
	})
	d.SetMaxWait(30 * time.Millisecond)

	d.Add("emby", "/strm/TV/Show/E01.strm")
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("auto flush never started")
	}

	closeDone := make(chan error, 1)
	go func() {
		closeDone <- d.Close(context.Background())
	}()

	select {
	case <-closeDone:
		t.Fatal("Close returned before in-flight flush goroutine completed")
	case <-time.After(40 * time.Millisecond):
	}

	close(release)
	if err := <-closeDone; err != nil {
		t.Fatalf("Close returned error: %v", err)
	}
	if !finished.Load() {
		t.Fatal("expected in-flight flush to have completed before Close returned")
	}
}
