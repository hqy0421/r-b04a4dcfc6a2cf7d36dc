package audit_test

import (
	"context"
	"path/filepath"
	"testing"

	"servicefederator/internal/audit"
	"servicefederator/internal/store"
)

func TestAuditAcceptsBufferedGapThenCleanAfterFill(t *testing.T) {
	ctx := context.Background()
	database := openStore(t, "consumer")
	auditor := audit.New(database)
	first, second := records(t)
	if _, err := database.Receive(ctx, "east", []store.Envelope{second}); err != nil {
		t.Fatalf("buffering a later sequence should succeed: %v", err)
	}
	report, err := auditor.Run(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !report.Healthy() {
		t.Fatalf("buffered gap produced audit findings: %+v", report.Findings)
	}
	if _, err := database.Receive(ctx, "east", []store.Envelope{first}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := database.ApplyInbox(ctx, "east", 1); err != nil {
		t.Fatal(err)
	}
	if _, _, err := database.ApplyInbox(ctx, "east", 2); err != nil {
		t.Fatal(err)
	}
	report, err = auditor.Run(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !report.Healthy() {
		t.Fatalf("clean inbox produced audit findings: %+v", report.Findings)
	}
}

func TestAuditFlagsAckAcrossRejectedRowWithoutReceipt(t *testing.T) {
	ctx := context.Background()
	database := openStore(t, "consumer")
	first, _ := records(t)
	if _, err := database.Receive(ctx, "east", []store.Envelope{first}); err != nil {
		t.Fatal(err)
	}
	// Simulate a legacy/partial write that moved the watermark over a rejected
	// row without a receipt; the audit must surface it.
	if _, err := database.DB().ExecContext(ctx, `UPDATE inbox SET status='rejected' WHERE source_cluster='east' AND sequence=1`); err != nil {
		t.Fatal(err)
	}
	if _, err := database.DB().ExecContext(ctx, `UPDATE peer_sequences SET inbound_ack=1 WHERE peer_id='east'`); err != nil {
		t.Fatal(err)
	}
	report, err := audit.New(database).Run(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if report.Healthy() {
		t.Fatal("missing rejection receipt was not reported")
	}
}

func openStore(t *testing.T, cluster string) *store.Store {
	t.Helper()
	value, err := store.Open(context.Background(), filepath.Join(t.TempDir(), cluster+".db"), cluster)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { value.Close() })
	return value
}

func records(t *testing.T) (store.Envelope, store.Envelope) {
	t.Helper()
	build := func(sequence, epoch, target int64) store.Envelope {
		record := store.ExportRecord{ID: "east:orders:" + string(rune('0'+epoch)), SourceCluster: "east", ServiceUID: "orders-east",
			Namespace: "default", Name: "orders", Epoch: epoch, Generation: epoch,
			Ports:     []store.PortContract{{Name: "http", Protocol: "http", Port: 80, TargetPort: int(target)}},
			Endpoints: []store.Endpoint{{UID: "orders-east-1", ServiceUID: "orders-east", Host: "fixture", InstanceGeneration: epoch}}}
		record.Digest, _ = record.CalculateDigest()
		return store.Envelope{PeerID: "consumer", Sequence: sequence, Record: record}
	}
	return build(1, 1, 18081), build(2, 2, 18082)
}
