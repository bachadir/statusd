package store

import (
	"errors"
	"testing"

	"statusd/internal/model"
)

// A broken check kept g/a down from 22:00 day 1 to 02:00 day 2 (it was really up);
// a real 10-minute outage at 03:00 day 2 must survive the correction.
func TestCorrectHistory(t *testing.T) {
	s := openSingle(t, t.TempDir(), freePort(t))
	defer s.Close()
	day := int64(1_800_000_000) / 86400 * 86400 // midnight UTC
	d1, d2 := dayOf(day), dayOf(day+86400)
	run := func(from, to int64, st model.Status, l model.Level) {
		for ts := from; ts < to; ts += 60 {
			tk := tick("g/a", st, l)
			tk.Interval = 60
			mustApply(t, s, CmdRecordTick, ts, "", tk)
		}
	}
	run(day+20*3600, day+22*3600, model.Operational, model.OK)
	run(day+22*3600, day+26*3600, model.MajorOutage, model.Down) // the false outage, over midnight
	run(day+26*3600, day+27*3600, model.Operational, model.OK)
	run(day+27*3600, day+27*3600+600, model.MajorOutage, model.Down) // real
	run(day+27*3600+600, day+28*3600, model.Operational, model.OK)

	daily := func() map[string]map[string]float64 {
		m, err := s.Daily(d1)
		if err != nil {
			t.Fatal(err)
		}
		return m["g/a"]
	}
	if got := daily()[d1]["major_outage"]; got != 7200 {
		t.Fatalf("setup: day 1 outage seconds %v", got)
	}

	now := day + 28*3600
	fix := CorrectHistory{Components: []string{"g/a"}, From: day + 22*3600, To: day + 26*3600, Status: "operational", Reason: "a broken check reported an outage"}
	mustApply(t, s, CmdCorrectHistory, now, "admin", fix)

	m := daily()
	if m[d1]["major_outage"] != 0 || m[d1]["operational"] != 4*3600 {
		t.Fatalf("day 1 after correction: %v", m[d1])
	}
	if m[d2]["major_outage"] != 600 || m[d2]["operational"] != 4*3600-600 {
		t.Fatalf("day 2 after correction (real outage must stay): %v", m[d2])
	}
	ch, err := s.StatusChanges("g/a", 0, 100)
	if err != nil {
		t.Fatal(err)
	}
	var downs []int64
	for _, c := range ch {
		if c.Status == "major_outage" {
			downs = append(downs, c.TS)
		}
	}
	if len(downs) != 1 || downs[0] != day+27*3600 {
		t.Fatalf("timeline should keep only the real outage: %+v", ch)
	}

	for name, d := range map[string]CorrectHistory{
		"open window":  {Components: []string{"g/a"}, From: now - 600, To: now + 60, Status: "operational", Reason: "x"},
		"no reason":    {Components: []string{"g/a"}, From: day, To: day + 60, Status: "operational"},
		"bad status":   {Components: []string{"g/a"}, From: day, To: day + 60, Status: "fine", Reason: "x"},
		"unknown comp": {Components: []string{"zz/z"}, From: day, To: day + 60, Status: "operational", Reason: "x"},
		"too long":     {Components: []string{"g/a"}, From: day - 40*86400, To: day, Status: "operational", Reason: "x"},
		"reversed":     {Components: []string{"g/a"}, From: day + 60, To: day, Status: "operational", Reason: "x"},
	} {
		if err := tryApply(s, CmdCorrectHistory, now, "admin", d); !errors.Is(err, ErrValidation) {
			t.Errorf("%s: want validation error, got %v", name, err)
		}
	}
}

// A window that ends while the component is still down keeps it down after To.
func TestCorrectHistoryKeepsStatusAfterWindow(t *testing.T) {
	s := openSingle(t, t.TempDir(), freePort(t))
	defer s.Close()
	t0 := int64(1_800_000_000)
	mustApply(t, s, CmdRecordTick, t0, "", tick("g/a", model.Operational, model.OK))
	mustApply(t, s, CmdRecordTick, t0+60, "", tick("g/a", model.MajorOutage, model.Down))
	mustApply(t, s, CmdCorrectHistory, t0+600, "admin", CorrectHistory{Components: []string{"g/a"}, From: t0 + 60, To: t0 + 300, Status: "operational", Reason: "x"})
	ch, _ := s.StatusChanges("g/a", 0, 100)
	if len(ch) == 0 || ch[0].Status != "major_outage" || ch[0].TS != t0+300 {
		t.Fatalf("latest change should restore the outage at To: %+v", ch)
	}
	cs, err := s.Components()
	if err != nil || cs["g/a"].EffectiveSince != t0+300 {
		t.Fatalf("since should follow the latest change: %+v %v", cs["g/a"], err)
	}
}

// A manual status set and cleared between ticks: the uptime bar recorded whole ticks
// (180 s) for 160 s of timeline. None may stay behind once the day has no outage left.
func TestCorrectHistoryTickRemainder(t *testing.T) {
	s := openSingle(t, t.TempDir(), freePort(t))
	defer s.Close()
	t0 := int64(1_800_000_000)/86400*86400 + 3600
	mustApply(t, s, CmdRecordTick, t0, "", tick("g/a", model.Operational, model.OK))
	mustApply(t, s, CmdSetOverride, t0+30, "admin", SetOverride{Component: "g/a", Status: model.MajorOutage, Reason: "test"})
	for _, ts := range []int64{t0 + 60, t0 + 120, t0 + 180} {
		mustApply(t, s, CmdRecordTick, ts, "", tick("g/a", model.Operational, model.OK))
	}
	mustApply(t, s, CmdClearOverride, t0+190, "admin", ClearOverride{Component: "g/a"})
	mustApply(t, s, CmdRecordTick, t0+240, "", tick("g/a", model.Operational, model.OK))
	mustApply(t, s, CmdCorrectHistory, t0+600, "admin", CorrectHistory{Components: []string{"g/a"}, From: t0 + 20, To: t0 + 200, Status: "operational", Reason: "x"})
	m, _ := s.Daily(dayOf(t0))
	if got := m["g/a"][dayOf(t0)]; got["major_outage"] != 0 || got["operational"] != 300 {
		t.Fatalf("remainder left behind: %v", got)
	}
}
