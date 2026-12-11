package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"

	"shmfolio/internal/control"
	"shmfolio/internal/producer"
	"shmfolio/internal/region"
)

type application struct {
	stdin  io.Reader
	stdout io.Writer
	stderr io.Writer
}

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	app := application{os.Stdin, os.Stdout, os.Stderr}
	if err := app.run(ctx, os.Args[1:]); err != nil {
		if !errors.Is(err, flag.ErrHelp) {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	}
}

func (a application) run(ctx context.Context, args []string) error {
	if len(args) == 0 {
		a.usage()
		return flag.ErrHelp
	}
	switch args[0] {
	case "help", "-h", "--help":
		a.usage()
		return nil
	case "serve":
		return a.serve(ctx, args[1:])
	case "call":
		return a.call(ctx, args[1:])
	case "emit":
		return a.emit(ctx, args[1:])
	case "ingest":
		return a.ingest(ctx, args[1:])
	case "capture":
		return a.capture(ctx, args[1:])
	case "follow":
		return a.follow(ctx, args[1:])
	case "page":
		return a.page(args[1:])
	case "inspect":
		return a.inspect(ctx, args[1:])
	case "snapshot":
		return a.snapshotCmd(ctx, args[1:])
	case "view":
		return a.snapshotCmd(ctx, args[1:])
	case "audit":
		return a.audit(ctx, args[1:])
	case "memory":
		return a.memory(ctx, args[1:])
	case "archive":
		return a.archive(ctx, args[1:])
	case "report":
		return a.report(ctx, args[1:])
	case "exercise":
		return a.exercise(ctx, args[1:])
	default:
		return fmt.Errorf("unknown command %q, see shmfolio help", args[0])
	}
}

func (a application) usage() {
	fmt.Fprint(a.stderr, `ShmFolio reads local measurement pages through shared mappings.

serve      Run the single-writer service and Unix control socket
emit       Publish deterministic measurement pages
ingest     Stream measurement batches from newline-delimited JSON
call       Perform a single control operation
capture    Borrow, read mmap pages, and give them back
follow     Follow live measurements from a subscriber position
page       Read bytes for one existing leased page descriptor
inspect    Read a physical slot range without creating a subscriber
snapshot   Pin a read-only ring view and verify slots in segments
view       Alias for snapshot
report     Track writer and reader progress across observation intervals
audit      Reconcile descriptors against read-only mapped data
memory     Compare backing file residency with the observer mapping
archive    Record, inspect or replay captured measurement pages
exercise   Run bounded concurrent synthetic producers and readers

Each command accepts -h for options.
`)
}

func (a application) flags(name string) *flag.FlagSet {
	flags := flag.NewFlagSet(name, flag.ContinueOnError)
	flags.SetOutput(a.stderr)
	return flags
}

type endpoint struct {
	socket  string
	timeout time.Duration
}

func (e *endpoint) add(flags *flag.FlagSet) {
	flags.StringVar(&e.socket, "socket", ".run/control.sock", "Unix control socket")
	flags.DurationVar(&e.timeout, "timeout", 5*time.Second, "control request timeout")
}

func (e endpoint) client() control.Client {
	return control.Client{Path: e.socket, Timeout: e.timeout}
}

func layoutFlags(flags *flag.FlagSet, defaultSlots int) *region.Layout {
	layout := new(region.Layout)
	flags.IntVar(&layout.Slots, "slots", defaultSlots, "physical ring slots")
	flags.IntVar(&layout.SlotBytes, "slot-bytes", os.Getpagesize(), "byte width of one slot")
	return layout
}

func parse(flags *flag.FlagSet, args []string) error {
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return fmt.Errorf("unexpected argument %q", flags.Arg(0))
	}
	return nil
}

func (a application) serve(ctx context.Context, args []string) error {
	flags := a.flags("serve")
	root := flags.String("root", ".run", "directory for shared regions")
	socket := flags.String("socket", "", "Unix control socket (default under root)")
	layout := layoutFlags(flags, 16)
	lease := flags.Duration("lease", 30*time.Second, "page lease duration")
	session := flags.Duration("session", 2*time.Minute, "idle subscriber duration")
	maxSessions := flags.Int("subscribers", 64, "maximum active subscribers")
	maxLoans := flags.Int("loans", 8, "maximum loans per subscriber")
	eventCapacity := flags.Int("events", 256, "retained event records")
	snapshotTTL := flags.Duration("snapshot-ttl", 2*time.Minute, "idle lifetime of a pinned inspection view")
	maxSnapshots := flags.Int("snapshots", 16, "maximum concurrent inspection snapshots")
	sweep := flags.Duration("sweep", 100*time.Millisecond, "lease reaping interval")
	maxConnections := flags.Int("connections", 128, "maximum control connections")
	idle := flags.Duration("idle", 15*time.Second, "control connection idle timeout")
	if err := parse(flags, args); err != nil {
		return err
	}
	if *socket == "" {
		*socket = *root + "/control.sock"
	}
	cfg := producer.Defaults(*root)
	cfg.Layout = *layout
	cfg.LeaseTTL = *lease
	cfg.SessionTTL = *session
	cfg.MaxSessions = *maxSessions
	cfg.MaxLoans = *maxLoans
	cfg.EventCapacity = *eventCapacity
	cfg.SnapshotTTL = *snapshotTTL
	cfg.MaxSnapshots = *maxSnapshots
	store, err := producer.New(cfg)
	if err != nil {
		return err
	}
	server := control.ServerDefaults(*socket)
	server.SweepInterval = *sweep
	server.MaxConnections = *maxConnections
	server.IdleTimeout = *idle
	server.Ready = func(path string) { fmt.Fprintln(a.stderr, "listening", path) }
	return errors.Join(control.Serve(ctx, store, server), store.Close())
}
