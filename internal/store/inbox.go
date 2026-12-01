package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

func (s *Store) Receive(ctx context.Context, sourceCluster string, envelopes []Envelope) (ReceiveResult, error) {
	result := ReceiveResult{SourceCluster: sourceCluster}
	if err := validateID("source cluster", sourceCluster); err != nil {
		return result, err
	}
	if sourceCluster == s.clusterID {
		return result, fmt.Errorf("source cluster cannot equal local cluster")
	}
	if len(envelopes) == 0 {
		ack, err := s.inboundAck(ctx, sourceCluster)
		result.AckSequence = ack
		return result, err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return result, fmt.Errorf("begin inbox transaction: %w", err)
	}
	defer tx.Rollback()
	currentAck, err := inboundAckTx(ctx, tx, sourceCluster)
	if err != nil {
		return result, err
	}
	// Records are persisted independently of their position: a record that lies
	// beyond a missing sequence is buffered for retry, but the acknowledgement
	// stays at the contiguous frontier and reconciliation never reads it until
	// the gap is filled. A repeated sequence is accepted only when it carries
	// the digest already persisted, including for rows below the frontier while
	// they are still retained.
	now := time.Now().UTC()
	for _, envelope := range envelopes {
		if err := validateEnvelope(sourceCluster, envelope); err != nil {
			return result, err
		}
		var existingDigest string
		err := tx.QueryRowContext(ctx, `SELECT digest FROM inbox WHERE source_cluster=? AND sequence=?`,
			sourceCluster, envelope.Sequence).Scan(&existingDigest)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return result, fmt.Errorf("check inbox duplicate: %w", err)
		}
		if err == nil {
			if existingDigest != envelope.Record.Digest {
				return result, fmt.Errorf("sequence %d changed digest: %w", envelope.Sequence, ErrDigestMismatch)
			}
			result.Duplicate++
			continue
		}
		if envelope.Sequence <= currentAck {
			// The acknowledgement already crossed this sequence and its row was
			// compacted, so the original digest cannot be verified. Refuse the
			// replay rather than silently accept an unverifiable rewrite.
			return result, fmt.Errorf("sequence %d is below ack %d and no retained digest: %w",
				envelope.Sequence, currentAck, ErrDigestMismatch)
		}
		recordJSON, err := marshalJSON(envelope.Record)
		if err != nil {
			return result, fmt.Errorf("marshal envelope %d: %w", envelope.Sequence, err)
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO inbox(source_cluster,sequence,record_id,record_json,digest,status,received_at)
			VALUES(?,?,?,?,?,'received',?)`, sourceCluster, envelope.Sequence, envelope.Record.ID, recordJSON,
			envelope.Record.Digest, dbTime(now)); err != nil {
			return result, fmt.Errorf("write inbox sequence %d: %w", envelope.Sequence, err)
		}
		result.Accepted++
		if envelope.Sequence > result.HighestSequence {
			result.HighestSequence = envelope.Sequence
		}
	}
	if err := tx.Commit(); err != nil {
		return result, fmt.Errorf("commit inbox: %w", err)
	}
	result.AckSequence, err = s.inboundAck(ctx, sourceCluster)
	if err != nil {
		return result, err
	}
	blockedAt, highest, err := s.inboxFrontier(ctx, sourceCluster)
	if err != nil {
		return result, err
	}
	if highest > blockedAt {
		result.BlockedAt = blockedAt
		result.Error = fmt.Sprintf("sequence %d is missing; later records are buffered for retry", blockedAt)
	}
	return result, nil
}

// validateEnvelope checks the per-record invariants that must hold before the
// row is made durable. They are independent of receive order.
func validateEnvelope(sourceCluster string, envelope Envelope) error {
	if envelope.Sequence < 1 {
		return fmt.Errorf("envelope sequence %d must be positive", envelope.Sequence)
	}
	if envelope.Record.SourceCluster != sourceCluster {
		return fmt.Errorf("envelope %d claims source %q", envelope.Sequence, envelope.Record.SourceCluster)
	}
	if err := envelope.Record.Validate(); err != nil {
		return fmt.Errorf("validate envelope %d: %w", envelope.Sequence, err)
	}
	return nil
}

// inboxFrontier returns the first sequence above the acknowledged frontier
// that is not persisted (the next record a retry must supply) and the highest
// persisted sequence for the source. Any hole between them means records are
// buffered but not yet projectable.
func (s *Store) inboxFrontier(ctx context.Context, sourceCluster string) (blockedAt, highest int64, err error) {
	ack, err := s.inboundAck(ctx, sourceCluster)
	if err != nil {
		return 0, 0, err
	}
	rows, err := s.db.QueryContext(ctx, `SELECT sequence FROM inbox WHERE source_cluster=? AND sequence>? ORDER BY sequence`, sourceCluster, ack)
	if err != nil {
		return 0, 0, fmt.Errorf("read inbox frontier: %w", err)
	}
	defer rows.Close()
	blockedAt = ack + 1
	gapped := false
	for rows.Next() {
		var sequence int64
		if err := rows.Scan(&sequence); err != nil {
			return 0, 0, fmt.Errorf("scan inbox frontier: %w", err)
		}
		if sequence > highest {
			highest = sequence
		}
		if gapped {
			continue
		}
		if sequence == blockedAt {
			blockedAt++
			continue
		}
		// Rows ascend, so anything past the expected sequence is a hole.
		gapped = true
	}
	if err := rows.Err(); err != nil {
		return 0, 0, fmt.Errorf("iterate inbox frontier: %w", err)
	}
	return blockedAt, highest, nil
}

// PendingInbox returns only records that can be projected now: for each
// source it starts at the acknowledged frontier and stops at the first missing
// sequence. Records buffered beyond a gap stay in the inbox for retry and are
// deliberately invisible to reconciliation until every earlier sequence is
// resolved, so a blocked source cannot influence the multi-source decision.
func (s *Store) PendingInbox(ctx context.Context, limit int) ([]Envelope, error) {
	if limit < 1 || limit > 1000 {
		limit = 100
	}
	rows, err := s.db.QueryContext(ctx, `SELECT DISTINCT source_cluster FROM inbox WHERE status='received' ORDER BY source_cluster`)
	if err != nil {
		return nil, fmt.Errorf("read pending inbox sources: %w", err)
	}
	var sources []string
	for rows.Next() {
		var source string
		if err := rows.Scan(&source); err != nil {
			rows.Close()
			return nil, fmt.Errorf("scan inbox source: %w", err)
		}
		sources = append(sources, source)
	}
	if err := rows.Close(); err != nil {
		return nil, fmt.Errorf("close inbox sources: %w", err)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate inbox sources: %w", err)
	}
	envelopes := make([]Envelope, 0, limit)
	for _, source := range sources {
		if len(envelopes) >= limit {
			break
		}
		ack, err := s.inboundAck(ctx, source)
		if err != nil {
			return nil, err
		}
		for next := ack + 1; len(envelopes) < limit; next++ {
			var envelope Envelope
			var recordJSON, receivedText string
			err := s.db.QueryRowContext(ctx, `SELECT sequence,record_json,received_at FROM inbox
				WHERE source_cluster=? AND sequence=? AND status='received'`, source, next).
				Scan(&envelope.Sequence, &recordJSON, &receivedText)
			if errors.Is(err, sql.ErrNoRows) {
				break
			}
			if err != nil {
				return nil, fmt.Errorf("read pending inbox sequence %d of %q: %w", next, source, err)
			}
			envelope.PeerID = source
			if err := unmarshalJSON(recordJSON, &envelope.Record); err != nil {
				return nil, err
			}
			envelope.QueuedAt, err = parseDBTime(receivedText)
			if err != nil {
				return nil, err
			}
			envelopes = append(envelopes, envelope)
		}
	}
	return envelopes, nil
}

// MarkInboxRejected resolves a buffered record without applying it. It writes a
// rejection receipt in the same transaction as the status change, so the
// acknowledgement may cross the row: a rejection without a receipt would
// otherwise strand the watermark.
func (s *Store) MarkInboxRejected(ctx context.Context, sourceCluster string, sequence int64, reason string) error {
	if reason == "" {
		reason = "rejected"
	}
	now := time.Now().UTC()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin reject transaction: %w", err)
	}
	defer tx.Rollback()
	var recordJSON string
	err = tx.QueryRowContext(ctx, `SELECT record_json FROM inbox WHERE source_cluster=? AND sequence=? AND status='received'`,
		sourceCluster, sequence).Scan(&recordJSON)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrNotFound
	}
	if err != nil {
		return fmt.Errorf("read inbox row to reject: %w", err)
	}
	var record ExportRecord
	if err := unmarshalJSON(recordJSON, &record); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE inbox SET status='rejected',error=?,applied_at=?
		WHERE source_cluster=? AND sequence=? AND status='received'`, reason, dbTime(now), sourceCluster, sequence); err != nil {
		return fmt.Errorf("reject inbox: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO receipts(kind,source_cluster,service_uid,epoch,sequence,namespace,name,detail,created_at)
		VALUES('rejected',?,?,?,?,?,?,?,?)`, sourceCluster, record.ServiceUID, record.Epoch, sequence, record.Namespace,
		record.Name, reason, dbTime(now)); err != nil {
		return fmt.Errorf("write rejection receipt: %w", err)
	}
	if err := advanceInboundAck(ctx, tx, sourceCluster, now); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit rejection: %w", err)
	}
	return nil
}

func (s *Store) inboundAck(ctx context.Context, sourceCluster string) (int64, error) {
	var ack int64
	err := s.db.QueryRowContext(ctx, `SELECT COALESCE(MAX(inbound_ack),0) FROM peer_sequences WHERE peer_id=?`, sourceCluster).Scan(&ack)
	if err != nil {
		return 0, fmt.Errorf("read inbound ack: %w", err)
	}
	return ack, nil
}

func inboundAckTx(ctx context.Context, tx *sql.Tx, sourceCluster string) (int64, error) {
	var ack int64
	err := tx.QueryRowContext(ctx, `SELECT inbound_ack FROM peer_sequences WHERE peer_id=?`, sourceCluster).Scan(&ack)
	if errors.Is(err, sql.ErrNoRows) {
		now := time.Now().UTC()
		if _, err := tx.ExecContext(ctx, `INSERT INTO peers(id,base_url,priority,created_at,updated_at) VALUES(?, '', 100, ?, ?)`,
			sourceCluster, dbTime(now), dbTime(now)); err != nil {
			return 0, fmt.Errorf("create inbound peer: %w", err)
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO peer_sequences(peer_id,next_outbound,outbound_ack,inbound_ack,updated_at) VALUES(?,1,0,0,?)`,
			sourceCluster, dbTime(now)); err != nil {
			return 0, fmt.Errorf("create inbound watermark: %w", err)
		}
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("read inbound watermark: %w", err)
	}
	return ack, nil
}

// advanceInboundAck moves the contiguous acknowledgement over rows that are
// fully resolved. A projected row always carries its receipt, and a rejected
// row is only crossed once a receipt records the rejection. A row that is
// still unprojected, or rejected without a receipt, stops the watermark so it
// can never move past unresolved state.
func advanceInboundAck(ctx context.Context, tx *sql.Tx, sourceCluster string, now time.Time) error {
	ack, err := inboundAckTx(ctx, tx, sourceCluster)
	if err != nil {
		return err
	}
	for {
		var status string
		err := tx.QueryRowContext(ctx, `SELECT status FROM inbox WHERE source_cluster=? AND sequence=?`, sourceCluster, ack+1).Scan(&status)
		if errors.Is(err, sql.ErrNoRows) {
			break
		}
		if err != nil {
			return fmt.Errorf("read next inbox status: %w", err)
		}
		if status == "applied" {
			ack++
			continue
		}
		if status == "rejected" {
			var receiptCount int
			if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM receipts WHERE source_cluster=? AND sequence=?`,
				sourceCluster, ack+1).Scan(&receiptCount); err != nil {
				return fmt.Errorf("check rejection receipt: %w", err)
			}
			if receiptCount > 0 {
				ack++
				continue
			}
		}
		break
	}
	if _, err := tx.ExecContext(ctx, `UPDATE peer_sequences SET inbound_ack=?,updated_at=? WHERE peer_id=?`, ack, dbTime(now), sourceCluster); err != nil {
		return fmt.Errorf("advance inbound ack: %w", err)
	}
	return nil
}

func (s *Store) CompactInbox(ctx context.Context, sourceCluster string, retain int64) (int64, error) {
	if retain < 0 {
		return 0, fmt.Errorf("retain must be non-negative")
	}
	ack, err := s.inboundAck(ctx, sourceCluster)
	if err != nil {
		return 0, err
	}
	cutoff := ack - retain
	if cutoff <= 0 {
		return 0, nil
	}
	result, err := s.db.ExecContext(ctx, `DELETE FROM inbox WHERE source_cluster=? AND sequence<=? AND status IN ('applied','rejected')`,
		sourceCluster, cutoff)
	if err != nil {
		return 0, fmt.Errorf("compact inbox: %w", err)
	}
	count, err := result.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("count compacted inbox: %w", err)
	}
	return count, nil
}
