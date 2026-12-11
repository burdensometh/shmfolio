package producer

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"

	"shmfolio/internal/observe"
	"shmfolio/internal/pagepool"
	"shmfolio/internal/region"
)

const MaxBorrowPages = 64
const MaxPublishPages = 128

type session struct {
	token     string
	name      string
	opened    time.Time
	touched   time.Time
	next      uint64
	delivered uint64
	acked     uint64
	missing   uint64
	loans     map[string]loanState
}

type loanState struct {
	pages []region.Descriptor
	until time.Time
}

type Store struct {
	mu             sync.Mutex
	cfg            Config
	root           *region.RootLock
	mapping        *region.Mapping
	directory      *pagepool.Directory
	generation     Generation
	next           uint64
	instance       string
	started        time.Time
	sessions       map[string]*session
	snapshots      map[string]*snapshotEntry
	events         observe.Journal
	channels       observe.Channels
	counters       observe.Counters
	publishLatency observe.Histogram
	borrowLatency  observe.Histogram
	closed         bool
}

func New(cfg Config) (*Store, error) {
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	// Accept the "view/inspection" configuration spellings as aliases.
	if cfg.SnapshotTTL <= 0 {
		switch {
		case cfg.ViewTTL > 0:
			cfg.SnapshotTTL = cfg.ViewTTL
		case cfg.InspectionTTL > 0:
			cfg.SnapshotTTL = cfg.InspectionTTL
		default:
			cfg.SnapshotTTL = 2 * time.Minute
		}
	}
	if cfg.MaxSnapshots <= 0 {
		switch {
		case cfg.MaxViews > 0:
			cfg.MaxSnapshots = cfg.MaxViews
		case cfg.MaxInspections > 0:
			cfg.MaxSnapshots = cfg.MaxInspections
		default:
			cfg.MaxSnapshots = 16
		}
	}
	if cfg.Root == "" || cfg.LeaseTTL <= 0 || cfg.SessionTTL < cfg.LeaseTTL ||
		cfg.SessionTTL > 24*time.Hour || cfg.MaxSessions < 1 || cfg.MaxSessions > 4096 ||
		cfg.MaxLoans < 1 || cfg.MaxLoans > 256 || cfg.EventCapacity < 1 || cfg.EventCapacity > 65536 ||
		cfg.SnapshotTTL <= 0 || cfg.SnapshotTTL > 24*time.Hour ||
		cfg.MaxSnapshots < 1 || cfg.MaxSnapshots > 4096 {
		return nil, fmt.Errorf("invalid producer configuration")
	}
	if err := cfg.Layout.Validate(os.Getpagesize()); err != nil {
		return nil, err
	}
	root, err := region.LockRoot(cfg.Root)
	if err != nil {
		return nil, err
	}
	id, err := root.NextGeneration()
	if err != nil {
		return nil, errors.Join(err, root.Close())
	}
	instance := cfg.InstanceTag
	if instance == "" {
		instance, err = newToken()
		if err != nil {
			return nil, errors.Join(err, root.Close())
		}
	}
	mapping, generation, err := openGeneration(root.Dir(), id, cfg.Layout)
	if err != nil {
		return nil, errors.Join(err, root.Close())
	}
	s := &Store{
		cfg: cfg, root: root, mapping: mapping, generation: generation,
		directory: pagepool.New(cfg.Layout.Slots), next: 1,
		instance: instance, started: cfg.Now(), sessions: make(map[string]*session),
		snapshots: make(map[string]*snapshotEntry),
		events:    observe.NewJournal(cfg.EventCapacity), channels: observe.NewChannels(),
	}
	s.events.Log(s.started, observe.Event{Kind: "start", Generation: id})
	return s, nil
}

func openGeneration(root string, id uint64, layout region.Layout) (*region.Mapping, Generation, error) {
	mapping, err := region.Create(root, id, layout)
	if err != nil {
		return nil, Generation{}, err
	}
	identity, err := mapping.Identity()
	if err != nil {
		return nil, Generation{}, errors.Join(err, mapping.Remove())
	}
	return mapping, Generation{ID: id, Path: mapping.Path(), Layout: layout, Identity: identity}, nil
}

func newToken() (string, error) {
	var value [16]byte
	if _, err := rand.Read(value[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(value[:]), nil
}

func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	for _, session := range s.sessions {
		s.clearSession(session, s.cfg.Now())
	}
	clear(s.sessions)
	clear(s.snapshots)
	return errors.Join(s.mapping.Close(), s.root.Close())
}

func (s *Store) locked() (time.Time, error) {
	now := s.cfg.Now()
	if s.closed {
		return now, os.ErrClosed
	}
	s.reap(now)
	return now, nil
}

func (s *Store) Sweep() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.locked()
	return err
}
