package store

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"statusd/internal/model"
)

// Command types replicated through raft. Every command carries its own
// timestamp: the FSM never reads the clock, so all nodes apply identically.
const (
	CmdRecordTick         = "record_tick"
	CmdSetOverride        = "set_override"
	CmdClearOverride      = "clear_override"
	CmdSetSetting         = "set_setting"
	CmdUpsertIncident     = "upsert_incident"
	CmdAddIncidentUpdate  = "add_incident_update"
	CmdDeleteIncident     = "delete_incident"
	CmdRecordIncident     = "record_incident"    // a past incident, entered after the event
	CmdSetIncidentTimes   = "set_incident_times" // correct an incident's start or update times
	CmdUpsertMaintenance  = "upsert_maintenance"
	CmdDeleteMaintenance  = "delete_maintenance"
	CmdUpsertAnnouncement = "upsert_announcement"
	CmdDeleteAnnouncement = "delete_announcement"
	CmdWebhookDelivered   = "webhook_delivered"
	CmdCorrectHistory     = "correct_history" // rewrite a closed window of component history
)

// Settings keys.
const (
	SettingAutomationPaused = "automation_paused" // "1" freezes automatic statuses
)

// Command is the envelope stored in the raft log.
type Command struct {
	Type  string          `json:"type"`
	TS    int64           `json:"ts"`              // unix seconds, set by the submitter
	Actor string          `json:"actor,omitempty"` // human user (audit), empty for the system
	Data  json.RawMessage `json:"data"`
}

func NewCommand(typ string, ts int64, actor string, data any) (Command, error) {
	b, err := json.Marshal(data)
	if err != nil {
		return Command{}, err
	}
	return Command{Type: typ, TS: ts, Actor: actor, Data: b}, nil
}

// WebhookDelivered records the statuses a webhook now knows about (after a
// successful delivery, or as the silent baseline for new components).
type WebhookDelivered struct {
	Webhook  string                  `json:"webhook"`
	Statuses map[string]model.Status `json:"statuses"` // component ID -> status
}

func (w *WebhookDelivered) Validate() error {
	if w.Webhook == "" {
		return verr("webhook name is required")
	}
	for c, st := range w.Statuses {
		if c == "" || !st.Valid() {
			return verr("webhook %s: bad status %q for %q", w.Webhook, st, c)
		}
	}
	return nil
}

// TickComponent is one component's evaluation in a tick.
type TickComponent struct {
	ID         string          `json:"id"`
	Raw        model.Level     `json:"raw"`
	Auto       model.Level     `json:"auto"`
	AutoStatus model.Status    `json:"auto_status"`
	Automated  bool            `json:"automated"`
	Signals    json.RawMessage `json:"signals,omitempty"`
	FreshAge   *float64        `json:"fresh_age,omitempty"`
	FreshLevel *model.Level    `json:"fresh_level,omitempty"`
}

// RecordTick is committed by the leader after every evaluation.
type RecordTick struct {
	Node       string          `json:"node"`
	Interval   float64         `json:"interval"` // seconds this tick accounts for (uptime)
	Components []TickComponent `json:"components"`
	PruneDays  int             `json:"prune_days"` // drop history older than this many days (0 = keep)
}

type SetOverride struct {
	Component string       `json:"component"`
	Status    model.Status `json:"status"`
	Reason    string       `json:"reason"`
	Expires   int64        `json:"expires"` // 0 = manual until cleared
}

type ClearOverride struct {
	Component string `json:"component"`
}

type SetSetting struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

type Incident struct {
	ID            string           `json:"id"`
	Title         string           `json:"title"`
	Impact        string           `json:"impact"`
	State         string           `json:"state"`
	Created       int64            `json:"created"`
	Updated       int64            `json:"updated"`
	Resolved      int64            `json:"resolved"`
	PostmortemURL string           `json:"postmortem_url"`
	Author        string           `json:"author"`
	Recorded      int64            `json:"recorded"` // when it was entered after the event (0 = reported live)
	Components    []string         `json:"components"`
	Updates       []IncidentUpdate `json:"updates,omitempty"`
}

type IncidentUpdate struct {
	ID         string `json:"id"`
	IncidentID string `json:"incident_id"`
	TS         int64  `json:"ts"`
	State      string `json:"state"`
	Body       string `json:"body"`
	Author     string `json:"author"`
}

// UpsertIncident creates or edits an incident's metadata. When creating, a
// first update (FirstUpdate) is required.
type UpsertIncident struct {
	ID            string          `json:"id"`
	Title         string          `json:"title"`
	Impact        string          `json:"impact"`
	PostmortemURL string          `json:"postmortem_url"`
	Components    []string        `json:"components"`
	FirstUpdate   *IncidentUpdate `json:"first_update,omitempty"`
}

type AddIncidentUpdate struct {
	IncidentUpdate
}

// RecordIncident enters a past incident in one step, with its whole timeline.
// The FSM checks the times against the command's timestamp (none in the future)
// and requires the latest update to be "resolved".
type RecordIncident struct {
	ID            string           `json:"id"`
	Title         string           `json:"title"`
	Impact        string           `json:"impact"`
	PostmortemURL string           `json:"postmortem_url"`
	Components    []string         `json:"components"`
	Started       int64            `json:"started"` // 0 = the first update's time
	Updates       []IncidentUpdate `json:"updates"`
}

// SetIncidentTimes corrects an incident's start time and/or the times of some
// of its updates (update ID -> new time). The start must stay at or before the
// first update.
type SetIncidentTimes struct {
	ID      string           `json:"id"`
	Started int64            `json:"started"` // 0 = unchanged
	Updates map[string]int64 `json:"updates,omitempty"`
}

// MinIncidentTS is the earliest time an incident may be dated (2000-01-01, the
// first month the public API serves).
const MinIncidentTS int64 = 946684800

// CorrectHistory rewrites a past window of component history, for when the
// published status was wrong (a broken check, not a real outage): the status
// timeline in [From, To) becomes Status, and the seconds the uptime bars counted
// in other statuses over that window move to Status. Admin only, audited.
type CorrectHistory struct {
	Components []string `json:"components"`
	From       int64    `json:"from"`
	To         int64    `json:"to"`
	Status     string   `json:"status"`
	Reason     string   `json:"reason"`
}

// MaxCorrectWindow bounds one correction (the uptime bars keep 90 days).
const MaxCorrectWindow int64 = 31 * 86400

func (d *CorrectHistory) Validate() error {
	if len(d.Components) == 0 {
		return verr("pick at least one component")
	}
	if len(d.Components) > 100 {
		return verr("too many components")
	}
	for _, id := range d.Components {
		if strings.TrimSpace(id) == "" {
			return verr("empty component id")
		}
	}
	if d.From < MinIncidentTS || d.To <= d.From {
		return verr("the window must start from 2000 onwards and end after it starts")
	}
	if d.To-d.From > MaxCorrectWindow {
		return verr("correct at most 31 days at a time")
	}
	if !model.Status(d.Status).Valid() {
		return verr("invalid status %q", d.Status)
	}
	if r := strings.TrimSpace(d.Reason); r == "" || len(r) > 500 {
		return verr("a reason (up to 500 characters) is required")
	}
	return nil
}

type DeleteByID struct {
	ID string `json:"id"`
}

type Maintenance struct {
	ID         string   `json:"id"`
	Title      string   `json:"title"`
	Body       string   `json:"body"`
	Starts     int64    `json:"starts"`
	Ends       int64    `json:"ends"`
	Cancelled  bool     `json:"cancelled"`
	Created    int64    `json:"created"`
	Updated    int64    `json:"updated"`
	Author     string   `json:"author"`
	Components []string `json:"components"`
}

// ActiveAt: started and not yet ended (and not cancelled).
func (m *Maintenance) ActiveAt(ts int64) bool {
	return !m.Cancelled && m.Starts <= ts && ts < m.Ends
}

type Announcement struct {
	ID      string `json:"id"`
	Level   string `json:"level"`
	Title   string `json:"title"`
	Body    string `json:"body"`
	Starts  int64  `json:"starts"`
	Ends    int64  `json:"ends"` // 0 = until removed
	Created int64  `json:"created"`
	Updated int64  `json:"updated"`
	Author  string `json:"author"`
}

func (a *Announcement) ActiveAt(ts int64) bool {
	return a.Starts <= ts && (a.Ends == 0 || ts < a.Ends)
}

// ErrValidation marks bad user input (rejected before reaching raft).
var ErrValidation = errors.New("validation error")

func verr(format string, a ...any) error {
	return fmt.Errorf("%w: %s", ErrValidation, fmt.Sprintf(format, a...))
}

func (u *UpsertIncident) Validate() error {
	if strings.TrimSpace(u.ID) == "" {
		return verr("missing id")
	}
	if strings.TrimSpace(u.Title) == "" {
		return verr("title is required")
	}
	if !model.ValidImpact(u.Impact) {
		return verr("invalid impact %q", u.Impact)
	}
	if u.FirstUpdate != nil {
		if err := u.FirstUpdate.Validate(); err != nil {
			return err
		}
	}
	return nil
}

func (d *RecordIncident) Validate() error {
	up := UpsertIncident{ID: d.ID, Title: d.Title, Impact: d.Impact}
	if err := up.Validate(); err != nil {
		return err
	}
	if d.PostmortemURL != "" && !strings.HasPrefix(d.PostmortemURL, "https://") {
		return verr("postmortem URL must start with https://")
	}
	if len(d.Updates) == 0 {
		return verr("a past incident needs at least one update")
	}
	seen := map[string]bool{}
	for i := range d.Updates {
		u := &d.Updates[i]
		if err := u.Validate(); err != nil {
			return err
		}
		if seen[u.ID] {
			return verr("duplicate update id %s", u.ID)
		}
		seen[u.ID] = true
		if u.TS < MinIncidentTS {
			return verr("every update needs a date and time from 2000 onwards")
		}
	}
	if d.Started != 0 && d.Started < MinIncidentTS {
		return verr("the start must be from 2000 onwards")
	}
	return nil
}

func (d *SetIncidentTimes) Validate() error {
	if strings.TrimSpace(d.ID) == "" {
		return verr("missing id")
	}
	if d.Started == 0 && len(d.Updates) == 0 {
		return verr("nothing to change")
	}
	if d.Started != 0 && d.Started < MinIncidentTS {
		return verr("the start must be from 2000 onwards")
	}
	for id, ts := range d.Updates {
		if ts < MinIncidentTS {
			return verr("update %s: the time must be from 2000 onwards", id)
		}
	}
	return nil
}

func (u *IncidentUpdate) Validate() error {
	if strings.TrimSpace(u.ID) == "" {
		return verr("missing update id")
	}
	if !model.ValidIncidentState(u.State) {
		return verr("invalid incident state %q", u.State)
	}
	if strings.TrimSpace(u.Body) == "" {
		return verr("update text is required")
	}
	return nil
}

func (m *Maintenance) Validate() error {
	if strings.TrimSpace(m.ID) == "" {
		return verr("missing id")
	}
	if strings.TrimSpace(m.Title) == "" {
		return verr("title is required")
	}
	if m.Starts <= 0 || m.Ends <= m.Starts {
		return verr("the window must end after it starts")
	}
	return nil
}

func (a *Announcement) Validate() error {
	if strings.TrimSpace(a.ID) == "" {
		return verr("missing id")
	}
	if !model.ValidAnnouncementLevel(a.Level) {
		return verr("invalid level %q", a.Level)
	}
	if strings.TrimSpace(a.Title) == "" {
		return verr("title is required")
	}
	if a.Ends != 0 && a.Ends <= a.Starts {
		return verr("the announcement must end after it starts")
	}
	return nil
}

func (o *SetOverride) Validate() error {
	if o.Component == "" {
		return verr("missing component")
	}
	if !o.Status.Valid() {
		return verr("invalid status %q", o.Status)
	}
	if strings.TrimSpace(o.Reason) == "" {
		return verr("a reason is required")
	}
	return nil
}
