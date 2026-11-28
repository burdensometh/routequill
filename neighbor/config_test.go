package neighbor

import (
	"testing"
	"time"
)

func validConfig() Config {
	return Config{Version: 1, HelloMS: 30, HoldMS: 150, RefreshMS: 3000, LifetimeMS: 9000,
		Routers: []Router{{ID: "A"}, {ID: "B"}},
		Links:   []Link{{A: "A", B: "B", AToB: 10, BToA: 10}}}
}

func TestRetentionConfigBounds(t *testing.T) {
	cfg := validConfig()
	if err := cfg.Validate(); err != nil {
		t.Fatalf("baseline: %v", err)
	}
	cfg.RetentionMS = cfg.HoldMS
	if err := cfg.Validate(); err != nil {
		t.Fatalf("retention equal to hold should be valid: %v", err)
	}
	cfg.RetentionMS = cfg.HoldMS - 1
	if err := cfg.Validate(); err == nil {
		t.Fatal("retention below hold was accepted")
	}
	cfg.RetentionMS = 600_001
	if err := cfg.Validate(); err == nil {
		t.Fatal("retention above the cap was accepted")
	}
	if got := validConfig().RetentionFor(); got != 0 {
		t.Fatalf("unset retention should be zero, got %v", got)
	}
	cfg = validConfig()
	cfg.RetentionMS = 150
	if got := cfg.RetentionFor(); got != 150*time.Millisecond {
		t.Fatalf("RetentionFor = %v", got)
	}
}

func TestSendAndAcceptGreetingsRespectPause(t *testing.T) {
	table := New(map[RouterID]uint32{"B": 10}, time.Second, 5*time.Second)
	if _, err := table.SetPaused("B", true); err != nil {
		t.Fatal(err)
	}
	session, _ := table.Session("B")
	if table.AcceptsGreetings(session) {
		t.Fatal("paused session still accepted greetings")
	}
	if _, err := table.SetPaused("B", false); err != nil {
		t.Fatal(err)
	}
	session, _ = table.Session("B")
	if !table.AcceptsGreetings(session) {
		t.Fatal("resumed session did not accept greetings")
	}
}
