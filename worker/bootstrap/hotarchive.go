package bootstrap

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"stellar-explorer/worker/explorer"
	"stellar-explorer/worker/sep54"
)

// HotArchiveResult describes a run of HotArchive.
type HotArchiveResult struct {
	// Cursor is the explorer cursor and Checkpoint the newest checkpoint at
	// or below it, whose hot archive was read.
	Cursor, Checkpoint uint32
	// Read are the hot archive's entries per table, Missing the ones the
	// table lacked when they were verified, Added the rows inserted (none
	// with DryRun).
	Read, Missing, Added map[string]int64
	// Dropped are added rows deleted again: the network removed their
	// entries after the checkpoint (restored, then deleted).
	Dropped  map[string]int64
	Duration time.Duration
}

// HotArchive adds the contract data and code that were already evicted when
// the state tables were loaded from a checkpoint without the hot archive.
// It reads the hot archive of the newest checkpoint at or below the explorer
// cursor, so nothing above the cursor is written, and inserts the keys the
// tables lack, with archived = true. Ingest may run meanwhile: each batch
// commits alone, and a key ingest writes keeps its row. The archive is read
// twice: once to verify every bucket and count, then (unless dryRun) to
// write. After writing it replays the ledgers after the checkpoint, so an
// entry the network restored and deleted meanwhile doesn't come back.
func HotArchive(ctx context.Context, o Options, dryRun bool) (HotArchiveResult, error) {
	o = o.withDefaults()
	start := time.Now()
	conn, err := pgx.Connect(ctx, o.DSN)
	if err != nil {
		return HotArchiveResult{}, fmt.Errorf("connect to postgres: %w", err)
	}
	defer conn.Close(context.WithoutCancel(ctx))
	if err := explorer.CheckSchema(ctx, conn); err != nil {
		return HotArchiveResult{}, err
	}
	sc, loaded, err := explorer.ReadStateCheckpoint(ctx, conn)
	if err != nil {
		return HotArchiveResult{}, err
	}
	if !loaded {
		return HotArchiveResult{}, errors.New("the state tables were never loaded from a checkpoint (bootstrap --history-only): nothing to add to")
	}
	p, _, err := explorer.ReadCursor(ctx, conn, explorer.Pipeline)
	if err != nil {
		return HotArchiveResult{}, err
	}
	arch, has, err := o.connect(ctx)
	if err != nil {
		return HotArchiveResult{}, err
	}
	c := min(has.CurrentLedger, arch.GetCheckpointManager().PrevCheckpoint(p))
	res := HotArchiveResult{Cursor: p, Checkpoint: c}
	cp, err := openCheckpoint(ctx, arch, c, o.Log)
	if err != nil {
		return res, err
	}
	_ = cp.reader.Close()
	if err := samePipelineHash(ctx, conn, sc, c, cp.header.Hash); err != nil {
		return res, err
	}

	o.Log.Info("verifying the hot archive", "cursor", p, "checkpoint", c)
	dry := explorer.NewHotArchiveWriter(conn, o.Passphrase, true)
	if err := streamHotArchive(ctx, arch, c, dry, o); err != nil {
		return res, err
	}
	res.Read, res.Missing = dry.Counts()
	o.Log.Info("hot archive verified", "checkpoint", c, "entries", res.Read, "missing", res.Missing)
	if dryRun {
		res.Duration = time.Since(start)
		return res, nil
	}
	if p > c {
		if _, _, err := pickSource(ctx, o.Sources, c+1, p, o.Log); err != nil {
			return res, fmt.Errorf("the ledgers after checkpoint %d are needed to drop entries removed since: %w", c, err)
		}
	}
	w := explorer.NewHotArchiveWriter(conn, o.Passphrase, false)
	if err := streamHotArchive(ctx, arch, c, w, o); err != nil {
		return res, err
	}
	_, res.Added = w.Counts()
	if res.Dropped, err = dropRemovedSince(ctx, conn, o, c); err != nil {
		return res, fmt.Errorf("rows added from checkpoint %d, but replaying the ledgers after it failed, so entries removed since may be back: %w", c, err)
	}
	res.Duration = time.Since(start)
	o.Log.Info("hot archive added", "checkpoint", c, "added", res.Added, "dropped", res.Dropped, "duration", res.Duration.Round(time.Millisecond))
	return res, nil
}

// samePipelineHash checks that checkpoint c's hash is the one the pipeline
// holds for that ledger, when it holds one: the state checkpoint's, or the
// ledger row's.
func samePipelineHash(ctx context.Context, conn *pgx.Conn, sc explorer.StateCheckpoint, c uint32, hash [32]byte) error {
	ours := sc.Hash[:]
	if c != sc.Checkpoint {
		err := conn.QueryRow(ctx, "SELECT hash FROM explorer.ledgers WHERE sequence = $1", int64(c)).Scan(&ours)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
	}
	if string(ours) != string(hash[:]) {
		return fmt.Errorf("checkpoint %d has hash %x, the explorer pipeline holds %x: the archive and the pipeline disagree", c, hash, ours)
	}
	return nil
}

// dropRemovedSince replays the ledgers after checkpoint c up to the explorer
// cursor and deletes the added rows whose entries the network removed in
// them. Ledgers ingest applies after this find those rows and handle them as
// usual.
func dropRemovedSince(ctx context.Context, conn *pgx.Conn, o Options, c uint32) (map[string]int64, error) {
	dropped := map[string]int64{}
	p, _, err := explorer.ReadCursor(ctx, conn, explorer.Pipeline)
	if err != nil || p <= c {
		return dropped, err
	}
	src, _, err := pickSource(ctx, o.Sources, c+1, p, o.Log)
	if err != nil {
		return nil, err
	}
	for seq := c + 1; seq <= p; seq++ {
		obj, err := src.GetLedger(ctx, seq)
		if err != nil {
			return nil, fmt.Errorf("ledger %d from %s: %w", seq, src.Name(), err)
		}
		lcm, _, err := sep54.DecodeLedger(seq, obj.Body)
		if err != nil {
			return nil, err
		}
		n, err := explorer.DropRemoved(ctx, conn, o.Passphrase, c, lcm)
		if err != nil {
			return nil, err
		}
		for t, v := range n {
			dropped[t] += v
		}
	}
	return dropped, nil
}
