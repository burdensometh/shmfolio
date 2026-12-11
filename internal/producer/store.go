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
	mu              sync.Mutex
	cfg             Config
	root            *region.RootLock
	mapping         *region.Mapping
	directory       *pagepool.Directory
	generation      Generation
	next            uint64
	generationStart uint64
	syncedThrough   uint64
	prunedThrough   uint64
	gaps            []Gap
	recovery        Recovery
	instance        string
	started         time.Time
	sessions        map[string]*session
	events          observe.Journal
	channels        observe.Channels
	counters        observe.Counters
	publishLatency  observe.Histogram
	borrowLatency   observe.Histogram
	closed          bool
}

func New(cfg Config) (*Store, error) {
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Root == "" || cfg.LeaseTTL <= 0 || cfg.SessionTTL < cfg.LeaseTTL ||
		cfg.SessionTTL > 24*time.Hour || cfg.MaxSessions < 1 || cfg.MaxSessions > 4096 ||
		cfg.MaxLoans < 1 || cfg.MaxLoans > 256 || cfg.EventCapacity < 1 || cfg.EventCapacity > 65536 {
		return nil, fmt.Errorf("invalid producer configuration")
	}
	if err := cfg.Layout.Validate(os.Getpagesize()); err != nil {
		return nil, err
	}
	root, err := region.LockRoot(cfg.Root)
	if err != nil {
		return nil, err
	}
	instance := cfg.InstanceTag
	if instance == "" {
		instance, err = newToken()
		if err != nil {
			return nil, errors.Join(err, root.Close())
		}
	}
	state, hasState, err := readState(root.Dir())
	if err != nil {
		return nil, errors.Join(err, root.Close())
	}
	s := &Store{
		cfg: cfg, root: root, next: 1, generationStart: 1,
		instance: instance, started: cfg.Now(), sessions: make(map[string]*session),
		events: observe.NewJournal(cfg.EventCapacity), channels: observe.NewChannels(),
	}
	// Prefer the ring recorded in the sidecar so a restart keeps both the
	// geometry and the sequence stream. Only a root with no usable history
	// starts a brand-new generation at sequence one.
	if hasState && fileExists(generationPath(root.Dir(), state.Generation)) {
		recovered, err := s.adopt(root.Dir(), state)
		if err != nil {
			return nil, errors.Join(err, root.Close())
		}
		s.recovery = *recovered
		if err := s.persistState(false); err != nil {
			return nil, errors.Join(err, s.closeFiles())
		}
	} else if hasState {
		// The recorded region is gone. Keep its frontier so sequences are never
		// reissued, but start a fresh file and mark the lost window as damage.
		if err := s.create(root.Dir(), cfg.Layout, state.Generation); err != nil {
			return nil, errors.Join(err, root.Close())
		}
		s.carryFrontier(state)
		if err := s.persistState(true); err != nil {
			return nil, errors.Join(err, s.closeFiles())
		}
	} else if recovered, ok := discoverState(root, cfg.Layout); ok {
		state = recovered
		adopted, err := s.adopt(root.Dir(), state)
		if err != nil {
			return nil, errors.Join(err, root.Close())
		}
		s.recovery = *adopted
		if err := s.persistState(false); err != nil {
			return nil, errors.Join(err, s.closeFiles())
		}
	} else {
		if err := s.create(root.Dir(), cfg.Layout, 0); err != nil {
			return nil, errors.Join(err, root.Close())
		}
		if err := s.persistState(false); err != nil {
			return nil, errors.Join(err, s.closeFiles())
		}
	}
	s.events.Log(s.started, observe.Event{Kind: "start", Generation: s.generation.ID, Sequence: s.next})
	if s.recovery.Adopted {
		s.events.Log(s.started, observe.Event{Kind: "recover", Generation: s.generation.ID,
			Sequence: s.next, Pages: s.recovery.Recovered, Note: fmt.Sprintf("%d damaged", s.recovery.Damaged)})
	}
	return s, nil
}

func fileExists(path string) bool {
	info, err := os.Stat(path)
	return err == nil && info.Mode().IsRegular()
}

// discoverState reconstructs what it can without a sidecar by adopting the
// newest region file and scanning every surviving generation for its highest
// valid sequence, so a lost sidecar after a rotation cannot lower the frontier
// below a sequence that was already delivered.
func discoverState(root *region.RootLock, layout region.Layout) (diskState, bool) {
	generations, err := root.Generations()
	if err != nil || len(generations) == 0 {
		return diskState{}, false
	}
	var newestGen uint64
	var newestLayout region.Layout
	var floor uint64
	for _, gen := range generations {
		size, statErr := fileBytes(generationPath(root.Dir(), gen))
		if statErr != nil {
			continue
		}
		chosen, ok := chooseLayout(size, layout)
		if !ok {
			chosen, ok = inferLayout(size, layout.SlotBytes, Defaults("").Layout.SlotBytes)
		}
		if !ok {
			continue
		}
		if newestGen == 0 {
			newestGen, newestLayout = gen, chosen
		}
		if mapping, openErr := region.Open(generationPath(root.Dir(), gen), chosen); openErr == nil {
			for _, slot := range scanGeneration(mapping, gen) {
				if !slot.damaged {
					floor = max(floor, slot.sequence)
				}
			}
			_ = mapping.Close()
		}
	}
	if newestGen == 0 {
		return diskState{}, false
	}
	next := floor + 1
	if next == 0 {
		next = 1
	}
	return diskState{Generation: newestGen, Layout: newestLayout, GenerationStart: 1, NextSequence: next}, true
}

func (s *Store) create(root string, layout region.Layout, floor uint64) error {
	id, err := s.root.NextGeneration()
	if err != nil {
		return err
	}
	// A generation identity is never reused. If the recorded ring vanished, the
	// replacement still numbers above it so old descriptors cannot alias it.
	if id <= floor {
		id = floor + 1
	}
	mapping, generation, err := openGeneration(root, id, layout)
	if err != nil {
		return err
	}
	s.mapping = mapping
	s.generation = generation
	s.directory = pagepool.New(layout.Slots)
	s.next = 1
	s.generationStart = 1
	return nil
}

func (s *Store) adopt(root string, state diskState) (*Recovery, error) {
	mapping, generation, directory, recovery, err := recoverGeneration(root, state.Generation, state.Layout, state)
	if err != nil {
		return nil, err
	}
	s.mapping = mapping
	s.generation = generation
	s.directory = directory
	s.next = recovery.NextSequence
	s.generationStart = recovery.GenerationStart
	s.syncedThrough = recovery.SyncedThrough
	s.prunedThrough = state.PrunedThrough
	s.gaps = mergeGaps(state.Gaps, recovery.Gaps)
	recovery.Gaps = nil
	return recovery, nil
}

// carryFrontier keeps the recorded sequence stream when the backing region
// disappeared. The new file starts empty, so every position the old writer had
// assigned is reported as a gap instead of being silently reassigned.
func (s *Store) carryFrontier(state diskState) {
	first := max(state.GenerationStart, state.PrunedThrough+1)
	s.generationStart = first
	s.syncedThrough = 0
	s.prunedThrough = state.PrunedThrough
	s.next = max(state.NextSequence, first)
	s.recovery = Recovery{Adopted: false, Generation: s.generation.ID, NextSequence: s.next,
		GenerationStart: first}
	// The whole assigned window is gone from disk. Record it as one span so the
	// gap history stays bounded no matter how long the writer ran.
	if first < s.next {
		lost := []Gap{{First: first, Through: s.next - 1, Count: s.next - first, Reason: "missing"}}
		s.gaps = mergeGaps(state.Gaps, lost)
	} else {
		s.gaps = mergeGaps(state.Gaps)
	}
}

func (s *Store) closeFiles() error {
	if s.mapping == nil {
		return s.root.Close()
	}
	return errors.Join(s.mapping.Close(), s.root.Close())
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
	// Persist the frontier before the mapping goes away so a clean shutdown
	// can be picked up by the next process.
	stateErr := s.persistState(true)
	return errors.Join(stateErr, s.mapping.Close(), s.root.Close())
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
