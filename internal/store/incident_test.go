package store

import (
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"statusd/internal/model"
)

func tryApply(s *Store, typ string, ts int64, actor string, data any) error {
	c, err := NewCommand(typ, ts, actor, data)
	if err != nil {
		return err
	}
	return s.Apply(c, 5*time.Second)
}

func upd(id string, ts int64, state string) IncidentUpdate {
	return IncidentUpdate{ID: id, TS: ts, State: state, Body: state + " text"}
}

func TestRecordIncident(t *testing.T) {
	s := openSingle(t, t.TempDir(), freePort(t))
	defer s.Close()
	now := int64(1_800_000_000)
	start := now - 40*86400 // over a month ago

	rec := RecordIncident{ID: "inc-past", Title: "DNS slow", Impact: "major", Components: []string{"g/a"},
		Updates: []IncidentUpdate{ // out of order on purpose: the FSM sorts by time
			upd("u3", start+3600, model.IncidentResolved),
			upd("u1", start, model.IncidentInvestigating),
			upd("u2", start+600, model.IncidentIdentified),
		}}
	mustApply(t, s, CmdRecordIncident, now, "alice", rec)

	inc, err := s.Incident("inc-past")
	if err != nil {
		t.Fatal(err)
	}
	if inc.Created != start || inc.Resolved != start+3600 || inc.Updated != start+3600 || inc.Recorded != now ||
		inc.State != model.IncidentResolved || inc.Author != "alice" || len(inc.Updates) != 3 {
		t.Fatalf("recorded incident: %+v", inc)
	}
	// It is listed in the month it happened, not the month it was entered.
	list, _ := s.Incidents(IncidentFilter{CreatedSince: start - 1, CreatedBefore: start + 1})
	if len(list) != 1 {
		t.Fatalf("month filter: %d", len(list))
	}

	bad := []struct {
		name string
		rec  RecordIncident
	}{
		{"future", RecordIncident{ID: "x1", Title: "t", Impact: "minor", Updates: []IncidentUpdate{upd("a", now+60, model.IncidentResolved)}}},
		{"not resolved", RecordIncident{ID: "x2", Title: "t", Impact: "minor", Updates: []IncidentUpdate{upd("b", start, model.IncidentInvestigating)}}},
		{"before 2000", RecordIncident{ID: "x3", Title: "t", Impact: "minor", Updates: []IncidentUpdate{upd("c", 900_000_000, model.IncidentResolved)}}},
		{"start after first update", RecordIncident{ID: "x4", Title: "t", Impact: "minor", Started: start + 10, Updates: []IncidentUpdate{upd("d", start, model.IncidentResolved)}}},
		{"exists", RecordIncident{ID: "inc-past", Title: "t", Impact: "minor", Updates: []IncidentUpdate{upd("e", start, model.IncidentResolved)}}},
		{"no updates", RecordIncident{ID: "x5", Title: "t", Impact: "minor"}},
		{"http postmortem", RecordIncident{ID: "x6", Title: "t", Impact: "minor", PostmortemURL: "http://x", Updates: []IncidentUpdate{upd("f", start, model.IncidentResolved)}}},
	}
	for _, b := range bad {
		if err := tryApply(s, CmdRecordIncident, now, "alice", b.rec); !errors.Is(err, ErrValidation) {
			t.Errorf("%s: want validation error, got %v", b.name, err)
		}
	}

	// An explicit start before the first update is kept.
	mustApply(t, s, CmdRecordIncident, now, "alice", RecordIncident{ID: "inc-early", Title: "t", Impact: "minor", Started: start - 300,
		Updates: []IncidentUpdate{upd("g", start, model.IncidentResolved)}})
	if inc, _ := s.Incident("inc-early"); inc.Created != start-300 || inc.Resolved != start {
		t.Fatalf("explicit start: %+v", inc)
	}
}

func TestResolvedRollup(t *testing.T) {
	s := openSingle(t, t.TempDir(), freePort(t))
	defer s.Close()
	t0 := int64(1_800_000_000)
	mustApply(t, s, CmdUpsertIncident, t0, "bob", UpsertIncident{ID: "i", Title: "t", Impact: "minor", FirstUpdate: &IncidentUpdate{ID: "a", State: model.IncidentInvestigating, Body: "x"}})
	mustApply(t, s, CmdAddIncidentUpdate, t0+100, "bob", AddIncidentUpdate{addTo("i", "b", model.IncidentResolved)})
	mustApply(t, s, CmdAddIncidentUpdate, t0+200, "bob", AddIncidentUpdate{addTo("i", "c", model.IncidentResolved)}) // follow-up note
	if inc, _ := s.Incident("i"); inc.Resolved != t0+100 {
		t.Fatalf("follow-up moved resolved: %d", inc.Resolved)
	}
	// Reopened and resolved again: it ends at the final resolution.
	mustApply(t, s, CmdAddIncidentUpdate, t0+300, "bob", AddIncidentUpdate{addTo("i", "d", model.IncidentMonitoring)})
	if inc, _ := s.Incident("i"); inc.Resolved != 0 || inc.State != model.IncidentMonitoring {
		t.Fatalf("reopened: %+v", inc)
	}
	mustApply(t, s, CmdAddIncidentUpdate, t0+400, "bob", AddIncidentUpdate{addTo("i", "e", model.IncidentResolved)})
	if inc, _ := s.Incident("i"); inc.Resolved != t0+400 {
		t.Fatalf("re-resolved: %d", inc.Resolved)
	}
}

func TestSetIncidentTimes(t *testing.T) {
	s := openSingle(t, t.TempDir(), freePort(t))
	defer s.Close()
	t0 := int64(1_800_000_000)
	// Opened late: the first update went out at t0, the issue started 30 min earlier.
	mustApply(t, s, CmdUpsertIncident, t0, "bob", UpsertIncident{ID: "i", Title: "t", Impact: "minor", FirstUpdate: &IncidentUpdate{ID: "a", State: model.IncidentInvestigating, Body: "x"}})
	mustApply(t, s, CmdAddIncidentUpdate, t0+600, "bob", AddIncidentUpdate{addTo("i", "b", model.IncidentResolved)})

	mustApply(t, s, CmdSetIncidentTimes, t0+700, "bob", SetIncidentTimes{ID: "i", Started: t0 - 1800})
	inc, _ := s.Incident("i")
	if inc.Created != t0-1800 || inc.Resolved != t0+600 || inc.Recorded != 0 {
		t.Fatalf("start corrected: %+v", inc)
	}
	// Move the resolution earlier: resolved follows.
	mustApply(t, s, CmdSetIncidentTimes, t0+700, "bob", SetIncidentTimes{ID: "i", Updates: map[string]int64{"b": t0 + 300}})
	if inc, _ := s.Incident("i"); inc.Resolved != t0+300 {
		t.Fatalf("resolved not moved: %d", inc.Resolved)
	}
	// Moving the resolution before the first update makes "investigating" the latest: the state follows.
	mustApply(t, s, CmdSetIncidentTimes, t0+700, "bob", SetIncidentTimes{ID: "i", Updates: map[string]int64{"b": t0 - 60}})
	if inc, _ := s.Incident("i"); inc.State != model.IncidentInvestigating || inc.Resolved != 0 {
		t.Fatalf("state should follow the latest update: %+v", inc)
	}

	for name, d := range map[string]SetIncidentTimes{
		"start after first update": {ID: "i", Started: t0 + 10},
		"future":                   {ID: "i", Updates: map[string]int64{"a": t0 + 9999}},
		"foreign update":           {ID: "i", Updates: map[string]int64{"zzz": t0}},
		"unknown incident":         {ID: "nope", Started: t0},
		"nothing":                  {ID: "i"},
	} {
		if err := tryApply(s, CmdSetIncidentTimes, t0+700, "bob", d); !errors.Is(err, ErrValidation) {
			t.Errorf("%s: want validation error, got %v", name, err)
		}
	}
}

func TestRecordedSurvivesSnapshot(t *testing.T) {
	dir, addr := t.TempDir(), freePort(t)
	s := openSingle(t, dir, addr)
	now := int64(1_800_000_000)
	mustApply(t, s, CmdRecordIncident, now, "alice", RecordIncident{ID: "p", Title: "t", Impact: "minor",
		Updates: []IncidentUpdate{upd("a", now-86400, model.IncidentResolved)}})
	if err := s.Snapshot(); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s2 := openSingle(t, dir, addr)
	defer s2.Close()
	deadline := time.Now().Add(5 * time.Second)
	for {
		if inc, _ := s2.Incident("p"); inc != nil && inc.Recorded == now {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("recorded incident not restored")
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// A snapshot from before incidents.recorded existed restores with the column added.
func TestMigrateOldSnapshot(t *testing.T) {
	p := filepath.Join(t.TempDir(), "old.db")
	old, err := sql.Open("sqlite", "file:"+p)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := old.Exec(`CREATE TABLE incidents (id TEXT PRIMARY KEY, title TEXT NOT NULL, impact TEXT NOT NULL, state TEXT NOT NULL,
		created INTEGER NOT NULL, updated INTEGER NOT NULL, resolved INTEGER NOT NULL DEFAULT 0,
		postmortem_url TEXT NOT NULL DEFAULT '', author TEXT NOT NULL DEFAULT '');
		INSERT INTO incidents(id,title,impact,state,created,updated) VALUES('old','t','minor','resolved',1,2);`); err != nil {
		t.Fatal(err)
	}
	old.Close()
	db, err := openDB(p)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var rec int64
	if err := db.QueryRow(`SELECT recorded FROM incidents WHERE id='old'`).Scan(&rec); err != nil || rec != 0 {
		t.Fatalf("migrated column: %d %v", rec, err)
	}
	if _, err := openDB(p); err != nil { // idempotent
		t.Fatal(err)
	}
}

func addTo(inc, id, state string) IncidentUpdate {
	u := upd(id, 0, state)
	u.IncidentID = inc
	return u
}
