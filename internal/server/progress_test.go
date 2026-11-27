package server

import (
	"fmt"
	"maps"
	"math"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cplieger/plex-exporter/internal/library"
	"github.com/cplieger/plex-exporter/internal/metrics"
	"github.com/cplieger/plex-exporter/internal/sessions"
)

// progressFixture is a /status/sessions answer in the shape Plex 1.43.5
// sends (observed 2026-11-27): a transcode falling behind, a throttled one
// with its numbers quoted, a direct play that is buffering and one that
// plays.
const progressFixture = `{"MediaContainer":{"Metadata":[
	{"sessionKey":"slow","ratingKey":"1","type":"movie","viewOffset":150000,
	 "Player":{"state":"playing"},
	 "TranscodeSession":{"videoDecision":"transcode","throttled":"0","complete":"0","progress":2.0999999046325684,
	  "speed":0.80000001192092896,"maxOffsetAvailable":156.03103103103109,"timeStamp":1795798935.4834611}},
	{"sessionKey":"ahead","ratingKey":"1","type":"movie","viewOffset":"60000",
	 "Player":{"state":"paused"},
	 "TranscodeSession":{"videoDecision":"copy","throttled":true,"speed":"1.5","maxOffsetAvailable":"300"}},
	{"sessionKey":"buf","ratingKey":"1","type":"movie","viewOffset":1000,
	 "Player":{"state":"buffering"}},
	{"sessionKey":"dp","ratingKey":"1","type":"movie","viewOffset":1000,
	 "Player":{"state":"playing"}}]}}`

// progressByFamily returns each progress family's value by session.
func progressByFamily(t *testing.T, srv *Server) map[string]map[string]float64 {
	t.Helper()
	got := map[string]map[string]float64{}
	for _, d := range []*metrics.Desc{
		metrics.DescSessionBuffering, metrics.DescSessionTranscodeSpeed,
		metrics.DescSessionTranscodeThrottled, metrics.DescSessionTranscodeBuffer,
	} {
		got[d.Name] = map[string]float64{}
		for _, s := range series(t, srv, d) {
			got[d.Name][s.labels["session"]] = s.value
		}
	}
	return got
}

func TestCollect_session_progress_series(t *testing.T) {
	var ended atomic.Bool
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/status/sessions":
			if ended.Load() {
				// slow ends; ahead drops to direct play and starts buffering.
				fmt.Fprint(w, `{"MediaContainer":{"Metadata":[
					{"sessionKey":"ahead","ratingKey":"1","type":"movie","viewOffset":61000,"Player":{"state":"buffering"}}]}}`)
				return
			}
			fmt.Fprint(w, progressFixture)
		case "/library/metadata/1":
			fmt.Fprint(w, `{"MediaContainer":{"Metadata":[{"type":"movie","title":"A","librarySectionID":"1"}]}}`)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer ts.Close()
	srv := New(newTestClient(t, ts))
	srv.Name, srv.ID = "srv", "mid"
	srv.Libraries = []library.Library{{ID: "1", Name: "Movies", Type: library.TypeMovie}}
	srv.refreshSessions(t.Context())

	got := progressByFamily(t, srv)
	want := map[string]map[string]float64{
		metrics.DescSessionBuffering.Name:          {"slow": 0, "ahead": 0, "buf": 1, "dp": 0},
		metrics.DescSessionTranscodeSpeed.Name:     {"slow": 0.80000001192092896, "ahead": 1.5},
		metrics.DescSessionTranscodeThrottled.Name: {"slow": 0, "ahead": 1},
		metrics.DescSessionTranscodeBuffer.Name:    {"slow": 156.03103103103109 - 150, "ahead": 240},
	}
	for name, w := range want {
		if !maps.EqualFunc(got[name], w, approxEqual) {
			t.Errorf("%s = %v, want %v", name, got[name], w)
		}
	}

	ended.Store(true)
	srv.refreshSessions(t.Context())
	got = progressByFamily(t, srv)
	want = map[string]map[string]float64{
		metrics.DescSessionBuffering.Name:          {"ahead": 1},
		metrics.DescSessionTranscodeSpeed.Name:     {},
		metrics.DescSessionTranscodeThrottled.Name: {},
		metrics.DescSessionTranscodeBuffer.Name:    {},
	}
	for name, w := range want {
		if !maps.Equal(got[name], w) {
			t.Errorf("after the poll that ends slow, buf and dp: %s = %v, want %v", name, got[name], w)
		}
	}
}

func approxEqual(a, b float64) bool { return math.Abs(a-b) < 1e-9 }

// TestCollect_session_progress_skips_what_Plex_left_out pins that a field
// Plex omits or sends malformed produces no series rather than a 0 that
// reads as a stalled transcode, and that the lead goes negative when the
// player is past the transcoder's output.
func TestCollect_session_progress_skips_what_Plex_left_out(t *testing.T) {
	tests := []struct {
		name string
		meta string
		want map[string]float64 // family name -> value; absent families must not appear
	}{
		{
			name: "no viewOffset",
			meta: `{"TranscodeSession":{"speed":1.2,"maxOffsetAvailable":100}}`,
			want: map[string]float64{metrics.DescSessionTranscodeSpeed.Name: 1.2},
		},
		{
			name: "no maxOffsetAvailable",
			meta: `{"viewOffset":5000,"TranscodeSession":{"throttled":1}}`,
			want: map[string]float64{metrics.DescSessionTranscodeThrottled.Name: 1},
		},
		{
			name: "malformed values",
			meta: `{"viewOffset":5000,"TranscodeSession":{"speed":"fast","throttled":"maybe","maxOffsetAvailable":"soon"}}`,
			want: map[string]float64{},
		},
		{
			name: "player past the transcoder",
			meta: `{"viewOffset":120500,"TranscodeSession":{"speed":0,"maxOffsetAvailable":"100"}}`,
			want: map[string]float64{
				metrics.DescSessionTranscodeSpeed.Name:  0,
				metrics.DescSessionTranscodeBuffer.Name: -20.5,
			},
		},
		{
			name: "player at the start",
			meta: `{"viewOffset":0,"TranscodeSession":{"maxOffsetAvailable":12.5}}`,
			want: map[string]float64{metrics.DescSessionTranscodeBuffer.Name: 12.5},
		},
		{
			name: "malformed viewOffset",
			meta: `{"viewOffset":"soon","TranscodeSession":{"maxOffsetAvailable":12.5}}`,
			want: map[string]float64{},
		},
		{
			name: "direct play",
			meta: `{"viewOffset":5000}`,
			want: map[string]float64{},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tracker := sessions.NewTracker()
			tracker.Sessions["s1"] = sessions.Session{
				PlayStarted: time.Now(),
				LastUpdate:  time.Now(),
				State:       sessions.StatePlaying,
				Meta:        testMeta(t, tt.meta),
			}
			srv := &Server{Sessions: tracker}
			got := map[string]float64{}
			for _, s := range gatherSamples(t, func(em *emitter) { srv.collectSessions(em, "Srv", "id1", nil) }) {
				if s.family == metrics.DescSessionTranscodeSpeed.Name ||
					s.family == metrics.DescSessionTranscodeThrottled.Name ||
					s.family == metrics.DescSessionTranscodeBuffer.Name {
					got[s.family] = s.value
				}
			}
			if !maps.EqualFunc(got, tt.want, approxEqual) {
				t.Errorf("transcode progress = %v, want %v", got, tt.want)
			}
		})
	}
}

// TestCollect_session_progress_by_state pins which tracked states emit the
// progress families: every state but stopped, whether or not the session has
// played yet, with buffering 1 only for a buffering player.
func TestCollect_session_progress_by_state(t *testing.T) {
	tests := []struct {
		state       sessions.State
		played      bool
		wantSeries  bool
		wantBuffers float64
	}{
		{state: sessions.StatePlaying, played: true, wantSeries: true},
		{state: sessions.StatePaused, played: true, wantSeries: true},
		{state: sessions.StateBuffering, played: true, wantSeries: true, wantBuffers: 1},
		{state: sessions.StateBuffering, wantSeries: true, wantBuffers: 1},
		{state: sessions.ParseState("seeking"), played: true, wantSeries: true},
		{state: sessions.StateStopped, played: true},
	}
	for _, tt := range tests {
		t.Run(fmt.Sprintf("%s played=%v", tt.state, tt.played), func(t *testing.T) {
			sess := sessions.Session{
				LastUpdate: time.Now(),
				State:      tt.state,
				Meta:       testMeta(t, `{"viewOffset":1000,"TranscodeSession":{"speed":1,"throttled":0,"maxOffsetAvailable":2}}`),
			}
			if tt.played {
				sess.PlayStarted = time.Now()
			}
			tracker := sessions.NewTracker()
			tracker.Sessions["s1"] = sess
			srv := &Server{Sessions: tracker}
			byDesc := byFamily(gatherSamples(t, func(em *emitter) { srv.collectSessions(em, "Srv", "id1", nil) }))
			var families []string
			for _, d := range []*metrics.Desc{
				metrics.DescSessionBuffering, metrics.DescSessionTranscodeSpeed,
				metrics.DescSessionTranscodeThrottled, metrics.DescSessionTranscodeBuffer,
			} {
				if len(byDesc[d.Name]) == 1 {
					families = append(families, d.Name)
				}
			}
			wantFamilies := 0
			if tt.wantSeries {
				wantFamilies = 4
			}
			if len(families) != wantFamilies {
				t.Fatalf("progress families = %v, want %d of them", families, wantFamilies)
			}
			if tt.wantSeries {
				if v := byDesc[metrics.DescSessionBuffering.Name][0].value; v != tt.wantBuffers {
					t.Errorf("buffering = %v, want %v", v, tt.wantBuffers)
				}
			}
		})
	}
}
