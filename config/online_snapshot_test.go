package config

import "testing"

func TestOnlineSnapshotIsOptInAndInitialOnly(t *testing.T) {
	cfg := Config{Snapshot: SnapshotConfig{Enabled: true, Mode: SnapshotModeInitial}}
	cfg.SetDefault()
	if cfg.IsOnlineSnapshot() || cfg.Slot.ProtoVersion != 2 {
		t.Fatal("legacy defaults changed")
	}
	cfg.Snapshot.Strategy = SnapshotStrategyOnline
	if !cfg.IsOnlineSnapshot() || cfg.Snapshot.Validate() != nil {
		t.Fatal("initial online snapshot should be valid")
	}
	cfg.Snapshot.Mode = SnapshotModeSnapshotOnly
	if cfg.Snapshot.Validate() == nil {
		t.Fatal("online snapshot must reject snapshot-only mode")
	}
	cfg.Snapshot.Mode = SnapshotModeInitial
	cfg.Snapshot.Resnapshot = true
	if cfg.Snapshot.Validate() == nil {
		t.Fatal("online snapshot must reject resnapshot in v1")
	}
}
