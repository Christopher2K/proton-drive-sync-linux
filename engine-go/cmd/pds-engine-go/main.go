// pds-engine-go is the Go sync engine for the MyGo migration, Phase 2.
//
// It speaks the same JSON-line Unix socket protocol as pds-engine-headless
// (Rust), so mygo-shell can drive either engine by setting PDS_ENGINE_BIN.
//
// Placeholder-mode orchestration (SPEC F5 / M3.4): the backend resolves
// the session layout per restart — external state dir
// ($XDG_DATA_HOME/proton-drive-sync/roots/<hash>/state.db + backing/) in
// placeholder mode, in-root .pds/state.db in plain mirror mode — probes
// FUSE before the engine starts, converts the layout before the mount,
// and mounts only after the engine initial sync. See
// docs/research/go-engine-migration.md.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"pds.dev/engine-go/internal/backend"
	"pds.dev/engine-go/internal/engine"
	"pds.dev/engine-go/internal/mode"
	"pds.dev/engine-go/internal/protocol"
	"pds.dev/engine-go/internal/session"
	"pds.dev/engine-go/internal/sidecar"
	"pds.dev/engine-go/internal/stubbackend"
)

func main() {
	os.Exit(run())
}

// run owns the process so every failure path unwinds through the deferred
// root-lock release and sidecar cleanup instead of os.Exit skipping them.
func run() int {
	root := flag.String("root", defaultRoot(), "local sync root folder (created if missing)")
	socketPath := flag.String("socket", defaultSocketPath(), "Unix socket path for control")
	sidecarCmd := flag.String("sidecar-cmd", "", "sidecar command override, e.g. 'node sidecar/dist/index.js'")
	cacheCapFlag := flag.String("cache-cap", "", "backing-cache cap (bytes with optional K/M/G/T suffix, or unlimited); overrides $PDS_CACHE_CAP and the persisted Settings choice")
	flag.Parse()

	logger := log.New(os.Stderr, "pds-engine-go: ", log.LstdFlags|log.Ltime)

	flagCap, err := parseFlagCap(*cacheCapFlag)
	if err != nil {
		logger.Printf("--cache-cap: %v", err)
		return 1
	}

	// Hold the per-root advisory lock for the whole process, before the
	// sidecar spawns or the backend opens the state DB / prepares the FUSE
	// mount. This rejects a duplicate engine for the same root even when it
	// uses a different socket path. See internal/engine/root_lock.go.
	rootLock, err := engine.AcquireRootLock(*root)
	if err != nil {
		logger.Printf("%v", err)
		return 1
	}
	defer func() {
		if err := rootLock.Close(); err != nil {
			logger.Printf("release root lock: %v", err)
		}
	}()
	logger.Printf("holding root lock %s", rootLock.Path())

	// Resolve the sidecar: an explicit --sidecar-cmd / $PDS_SIDECAR_CMD /
	// discovered installation runs the real engine; without one, fall back
	// to the protocol-identical stub so the shell still gets a sane state.
	var cmdOverride *string
	if *sidecarCmd != "" {
		cmdOverride = sidecarCmd
	}
	client, child, err := sidecar.SpawnSidecar(cmdOverride)
	if err != nil {
		logger.Printf("sidecar unavailable (%v); running as protocol stub", err)
	}

	var sess *session.Session
	if client != nil {
		var sidecarDone chan struct{}
		if child != nil {
			sidecarDone = make(chan struct{})
			// Reap every sidecar and preserve its exit status for diagnostics.
			// Notification EOF terminates the engine session; the shell then
			// performs a bounded restart from persisted state.
			go func() {
				defer close(sidecarDone)
				if err := child.Wait(); err != nil {
					logger.Printf("sidecar exited: %v", err)
				} else {
					logger.Print("sidecar exited")
				}
			}()
		}
		defer func() {
			client.Close()
			if child == nil {
				return
			}
			select {
			case <-sidecarDone:
			case <-time.After(2 * time.Second):
				child.Kill()
				<-sidecarDone
			}
		}()
		// The backend resolves DBPath/BackingDir/EvictionCap per session
		// (flag > env > persisted > 10GiB default) and restarts into a
		// new mode on SetMode, so this is the only wiring main owns.
		be := backend.New(backend.Config{Root: *root, CacheCapFlag: flagCap}, client, client.Close, func(u protocol.Update) {
			if sess != nil {
				sess.Emit(u)
			}
		})
		sess = session.New(session.Config{Root: *root, SocketPath: *socketPath}, be)
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		go be.Start(ctx)
		// The backend resolves the layout on every session restart. Do not resolve it
		// here: even a diagnostic call could adopt a freshly created in-root DB while
		// the backend is starting, racing its layout decision.
		logger.Printf("starting (root %s, socket %s) — engine live", *root, *socketPath)
		if err := sess.Run(ctx); err != nil {
			logger.Printf("session: %v", err)
			return 1
		}
		return 0
	}

	backend := stubbackend.New(func(u protocol.Update) {
		if sess != nil {
			sess.Emit(u)
		}
	})
	sess = session.New(session.Config{Root: *root, SocketPath: *socketPath}, backend)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	go backend.Start(ctx)

	logger.Printf("starting (root %s, socket %s) — skeleton, sync not implemented yet", *root, *socketPath)
	if err := sess.Run(ctx); err != nil {
		logger.Printf("session: %v", err)
		return 1
	}
	return 0
}

func parseFlagCap(raw string) (mode.CapOpt, error) {
	if raw == "" {
		return mode.CapOpt{}, nil
	}
	capVal, err := mode.ParseCacheCap(raw)
	if err != nil {
		return mode.CapOpt{}, fmt.Errorf("%w (try e.g. 10G, 500M, or unlimited)", err)
	}
	return mode.CapOpt{Present: true, Cap: capVal}, nil
}

func defaultRoot() string {
	if v := os.Getenv("PDS_SYNC_ROOT"); v != "" {
		return v
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "/tmp/pds-mygo-root"
	}
	return filepath.Join(home, "ProtonDrive")
}

func defaultSocketPath() string {
	if v := os.Getenv("PDS_ENGINE_GO_SOCK"); v != "" {
		return v
	}
	if dir := os.Getenv("XDG_RUNTIME_DIR"); dir != "" {
		return filepath.Join(dir, "pds-engine-go.sock")
	}
	return filepath.Join(os.TempDir(), "pds-engine-go.sock")
}
