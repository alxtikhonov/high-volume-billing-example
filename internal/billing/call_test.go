package billing

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"strings"
	"testing"
	"time"
)

// TestParseFlexibleTime covers the two wire formats the CDR accepts: RFC 3339
// strings from the HTTP API and Unix timestamps (seconds) published by the Lua
// scripts to the Redis Stream.
func TestParseFlexibleTime(t *testing.T) {
	t.Run("rfc3339 string", func(t *testing.T) {
		got, err := parseFlexibleTime(json.RawMessage(`"2026-12-16T08:00:00Z"`))
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		want := time.Date(2026, 12, 16, 8, 0, 0, 0, time.UTC)
		if !got.Equal(want) {
			t.Errorf("got %v, want %v", got, want)
		}
	})

	t.Run("unix seconds number", func(t *testing.T) {
		got, err := parseFlexibleTime(json.RawMessage(`1766000000`))
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		want := time.Unix(1766000000, 0).UTC()
		if !got.Equal(want) {
			t.Errorf("got %v, want %v", got, want)
		}
	})

	t.Run("empty raw value is the zero time", func(t *testing.T) {
		got, err := parseFlexibleTime(nil)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !got.IsZero() {
			t.Errorf("got %v, want zero time", got)
		}
	})

	t.Run("invalid value is an error", func(t *testing.T) {
		if _, err := parseFlexibleTime(json.RawMessage(`"not-a-time"`)); err == nil {
			t.Fatal("expected an error for an invalid time value")
		}
	})
}

// TestCDRUnmarshalJSON checks the mixed-format case: the HTTP API sends RFC 3339
// timestamps while the Lua scripts publish Unix seconds for the same struct.
func TestCDRUnmarshalJSON(t *testing.T) {
	t.Run("rfc3339 timestamps", func(t *testing.T) {
		raw := `{
			"session_id": "s1",
			"caller_id": "c1",
			"callee_id": "c2",
			"start_time": "2026-12-16T08:00:00Z",
			"end_time": "2026-12-16T08:01:00Z",
			"duration_sec": 60,
			"cost": 1.5,
			"rate_applied": 1.5
		}`
		var cdr CDR
		if err := json.Unmarshal([]byte(raw), &cdr); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		wantStart := time.Date(2026, 12, 16, 8, 0, 0, 0, time.UTC)
		wantEnd := time.Date(2026, 12, 16, 8, 1, 0, 0, time.UTC)
		if !cdr.StartTime.Equal(wantStart) || !cdr.EndTime.Equal(wantEnd) {
			t.Errorf("times = %v .. %v, want %v .. %v",
				cdr.StartTime, cdr.EndTime, wantStart, wantEnd)
		}
		if cdr.DurationSec != 60 || cdr.RateApplied != 1.5 {
			t.Errorf("id fields not decoded: %+v", cdr)
		}
	})

	t.Run("unix seconds timestamps", func(t *testing.T) {
		raw := `{
			"session_id": "s1",
			"caller_id": "c1",
			"callee_id": "c2",
			"start_time": 1766000000,
			"end_time": 1766000060
		}`
		var cdr CDR
		if err := json.Unmarshal([]byte(raw), &cdr); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		if !cdr.StartTime.Equal(time.Unix(1766000000, 0).UTC()) ||
			!cdr.EndTime.Equal(time.Unix(1766000060, 0).UTC()) {
			t.Errorf("times = %v .. %v", cdr.StartTime, cdr.EndTime)
		}
	})

	t.Run("invalid timestamps name the field", func(t *testing.T) {
		raw := `{"start_time": "nope", "end_time": "2026-12-16T08:00:00Z"}`
		var cdr CDR
		err := json.Unmarshal([]byte(raw), &cdr)
		if err == nil {
			t.Fatal("expected an error")
		}
		if !strings.Contains(err.Error(), "invalid start_time") {
			t.Errorf("error = %v, want it to name start_time", err)
		}
	})
}

// TestStartCallRejectsInvalidRequest runs without a Redis client: validation
// happens before the Lua script is invoked, so rdb can be nil here.
func TestStartCallRejectsInvalidRequest(t *testing.T) {
	cases := []struct {
		name string
		req  StartCallRequest
	}{
		{"missing caller", StartCallRequest{CalleeID: "c2", Rate: 1}},
		{"missing callee", StartCallRequest{CallerID: "c1", Rate: 1}},
		{"zero rate", StartCallRequest{CallerID: "c1", CalleeID: "c2", Rate: 0}},
		{"negative rate", StartCallRequest{CallerID: "c1", CalleeID: "c2", Rate: -1}},
		{"NaN rate", StartCallRequest{CallerID: "c1", CalleeID: "c2", Rate: math.NaN()}},
		{"infinite rate", StartCallRequest{CallerID: "c1", CalleeID: "c2", Rate: math.Inf(1)}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := StartCall(context.Background(), nil, tc.req)
			if !errors.Is(err, ErrInvalidRequest) {
				t.Fatalf("err = %v, want ErrInvalidRequest", err)
			}
		})
	}
}

// TestEndCallRejectsInvalidRequest: an empty session id is rejected before the
// Redis client is touched, so rdb can be nil.
func TestEndCallRejectsInvalidRequest(t *testing.T) {
	_, err := EndCall(context.Background(), nil, EndCallRequest{})
	if !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("err = %v, want ErrInvalidRequest", err)
	}
}
