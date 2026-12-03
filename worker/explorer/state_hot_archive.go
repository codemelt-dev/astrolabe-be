package explorer

import (
	"context"
	"fmt"

	"github.com/stellar/go-stellar-sdk/xdr"
)

// HotArchiveWriter adds the entries of a checkpoint's hot archive bucket
// list to the state tables: the persistent contract data and the contract
// code the network evicted, which the live bucket list leaves out. Rows go in
// with archived = true, and a key the table already holds keeps its row, so
// the writer is safe after a live load and next to ingest. With dryRun it
// writes nothing and counts the rows it would add.
type HotArchiveWriter struct {
	q          querier
	passphrase string
	dryRun     bool
	buf        map[*stateTable][]StateChange
	read       map[string]int64
	added      map[string]int64
}

// hotArchiveChunk bounds the rows of one statement.
const hotArchiveChunk = 5_000

// NewHotArchiveWriter returns a writer for the given network. q is a
// transaction, or a connection on which every statement commits alone.
func NewHotArchiveWriter(q querier, passphrase string, dryRun bool) *HotArchiveWriter {
	return &HotArchiveWriter{q: q, passphrase: passphrase, dryRun: dryRun,
		buf: map[*stateTable][]StateChange{}, read: map[string]int64{}, added: map[string]int64{}}
}

// Add buffers one hot archive entry.
func (w *HotArchiveWriter) Add(ctx context.Context, e xdr.LedgerEntry) error {
	c, ok, err := upsertChange(e, uint32(e.LastModifiedLedgerSeq), w.passphrase)
	if err != nil {
		return fmt.Errorf("hot archive: %w", err)
	}
	if !ok || !c.table.archivable {
		return fmt.Errorf("hot archive: a %s entry, which the network never archives", e.Data.Type)
	}
	c.vals[c.table.archiveCol] = true
	w.read[c.table.name]++
	w.buf[c.table] = append(w.buf[c.table], c)
	if len(w.buf[c.table]) >= hotArchiveChunk {
		return w.flush(ctx, c.table)
	}
	return nil
}

// Flush writes (or, dry, counts) every buffered row.
func (w *HotArchiveWriter) Flush(ctx context.Context) error {
	for _, t := range stateTables {
		if err := w.flush(ctx, t); err != nil {
			return err
		}
	}
	return nil
}

func (w *HotArchiveWriter) flush(ctx context.Context, t *stateTable) error {
	cs := w.buf[t]
	if len(cs) == 0 {
		return nil
	}
	var n int64
	if w.dryRun {
		if err := w.q.QueryRow(ctx, t.missingSQL, columnArrays(len(t.keyIdx), cs, func(c StateChange) []any { return c.key })...).Scan(&n); err != nil {
			return fmt.Errorf("count the missing %s rows: %w", t.name, err)
		}
	} else {
		tag, err := w.q.Exec(ctx, t.insertSQL, columnArrays(len(t.cols), cs, func(c StateChange) []any { return c.vals })...)
		if err != nil {
			return fmt.Errorf("insert archived %s rows: %w", t.name, err)
		}
		n = tag.RowsAffected()
	}
	w.added[t.name] += n
	w.buf[t] = cs[:0]
	return nil
}

// Counts returns the entries read and the rows added (dry: missing) per
// table.
func (w *HotArchiveWriter) Counts() (read, added map[string]int64) {
	read, added = map[string]int64{}, map[string]int64{}
	for k, v := range w.read {
		read[k] = v
	}
	for k, v := range w.added {
		added[k] = v
	}
	return read, added
}

// DropRemoved deletes the rows whose keys ledger lcm removes from the network
// while they are still archived and last modified at or before checkpoint.
// Those are entries the checkpoint's hot archive held that were restored and
// deleted after it: ingest's removal found no row yet, and a HotArchiveWriter
// working from that checkpoint brought them back.
func DropRemoved(ctx context.Context, q querier, passphrase string, checkpoint uint32, lcm xdr.LedgerCloseMeta) (map[string]int64, error) {
	changes, err := stateChangesOf(passphrase, lcm)
	if err != nil {
		return nil, fmt.Errorf("ledger %d: %w", lcm.LedgerSequence(), err)
	}
	removed := map[*stateTable][]StateChange{}
	for _, c := range changes {
		if c.op == opRemove && c.table.archivable {
			removed[c.table] = append(removed[c.table], c)
		}
	}
	dropped := map[string]int64{}
	for t, cs := range removed {
		args := append(columnArrays(len(t.keyIdx), cs, func(c StateChange) []any { return c.key }), int64(checkpoint))
		tag, err := q.Exec(ctx, t.staleSQL, args...)
		if err != nil {
			return nil, fmt.Errorf("drop removed %s rows: %w", t.name, err)
		}
		dropped[t.name] += tag.RowsAffected()
	}
	return dropped, nil
}
