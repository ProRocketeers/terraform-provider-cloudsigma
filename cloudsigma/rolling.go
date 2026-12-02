package cloudsigma

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/cloudsigma/cloudsigma-sdk-go/cloudsigma"
	"github.com/hashicorp/terraform-plugin-sdk/v2/diag"
)

// providerClient bundles the CloudSigma API client with process-wide
// coordination state shared across resources in a single Terraform run.
type providerClient struct {
	client  *cloudsigma.Client
	rolling *rollingCoordinator
	servers serverLocks
}

// serverLocks serializes drive resizes that stop the same server. Without it,
// a second resize sees the server the first one stopped, treats it as
// already stopped, and never restarts it.
type serverLocks struct {
	mu    sync.Mutex
	locks map[string]chan struct{}
}

// lockAll locks every server in uuids, in sorted order so two callers never
// deadlock, and returns a function that unlocks them all.
func (s *serverLocks) lockAll(ctx context.Context, uuids []string) (func(), error) {
	ids := slices.Clone(uuids)
	slices.Sort(ids)
	ids = slices.Compact(ids)

	var held []chan struct{}
	unlock := func() {
		for _, ch := range held {
			<-ch
		}
	}
	for _, id := range ids {
		s.mu.Lock()
		if s.locks == nil {
			s.locks = make(map[string]chan struct{})
		}
		ch, ok := s.locks[id]
		if !ok {
			ch = make(chan struct{}, 1)
			s.locks[id] = ch
		}
		s.mu.Unlock()
		select {
		case ch <- struct{}{}:
			held = append(held, ch)
		case <-ctx.Done():
			unlock()
			return nil, fmt.Errorf("cancelled while waiting for another drive resize on server %s: %w", id, ctx.Err())
		}
	}
	return unlock, nil
}

// rollingCoordinator serializes disruptive operations (such as server
// stop/update/start) per named rolling_group and trips a circuit breaker if
// any member in the group fails, preventing cascading outages across a pool.
type rollingCoordinator struct {
	mu     sync.Mutex
	groups map[string]*rollingGroupState
}

type rollingGroupState struct {
	sem     chan struct{}
	failed  bool
	failure string
}

func newRollingCoordinator() *rollingCoordinator {
	return &rollingCoordinator{
		groups: make(map[string]*rollingGroupState),
	}
}

func (c *rollingCoordinator) getGroup(name string) *rollingGroupState {
	c.mu.Lock()
	defer c.mu.Unlock()
	g, ok := c.groups[name]
	if !ok {
		g = &rollingGroupState{sem: make(chan struct{}, 1)}
		c.groups[name] = g
	}
	return g
}

// Acquire takes the exclusive slot for group (blocking until available or ctx
// cancels). If an earlier member of group failed, Acquire returns an error
// immediately without running the caller's operation.
//
// An empty group disables coordination and returns a no-op release function.
func (c *rollingCoordinator) Acquire(ctx context.Context, group string) (func(member string, opErr error), error) {
	if c == nil || group == "" {
		return func(string, error) {}, nil
	}

	g := c.getGroup(group)
	log.Printf("[INFO] [rolling] Waiting for slot in rolling_group=%q", group)
	cancelled := func() error {
		return fmt.Errorf("cancelled while waiting for rolling group %q (the wait counts against timeouts.update; raise it to cover every earlier member's restart): %w", group, ctx.Err())
	}
	select {
	case g.sem <- struct{}{}:
		// select picks randomly when both are ready, so a free slot can win over an expired ctx.
		if ctx.Err() != nil {
			<-g.sem
			return nil, cancelled()
		}
	case <-ctx.Done():
		return nil, cancelled()
	}

	c.mu.Lock()
	if g.failed {
		reason := g.failure
		c.mu.Unlock()
		<-g.sem
		return nil, fmt.Errorf("rolling group %q halted after earlier failure: %s", group, reason)
	}
	c.mu.Unlock()
	log.Printf("[INFO] [rolling] Acquired slot in rolling_group=%q", group)

	var once sync.Once
	release := func(member string, opErr error) {
		once.Do(func() {
			if opErr != nil {
				c.mu.Lock()
				if !g.failed {
					g.failed = true
					g.failure = fmt.Sprintf("%s: %v", member, opErr)
				}
				c.mu.Unlock()
				log.Printf("[WARN] [rolling] Circuit breaker tripped for rolling_group=%q by %s: %v", group, member, opErr)
			} else {
				log.Printf("[INFO] [rolling] Released slot in rolling_group=%q after %s succeeded", group, member)
			}
			<-g.sem
		})
	}
	return release, nil
}

var hookEnvVars = []string{
	"CLOUDSIGMA_RESTART_PHASE", "CLOUDSIGMA_SERVER_ID", "CLOUDSIGMA_SERVER_NAME",
	"CLOUDSIGMA_ROLLING_GROUP", "CLOUDSIGMA_SERVER_PRIVATE_IP",
}

// runRestartHook executes a shell command (pre_restart_command or
// post_restart_command) with server context exported as environment variables.
// The shell runs in its own process group so context cancellation terminates
// descendant commands (kubectl, talosctl, etc.) instead of hanging on open
// stdout/stderr pipes.
func runRestartHook(ctx context.Context, phase, command string, extraEnv map[string]string) error {
	if strings.TrimSpace(command) == "" {
		return nil
	}

	cmd := exec.CommandContext(ctx, "sh", "-c", command)
	killProcessGroupOnCancel(cmd)
	cmd.WaitDelay = 5 * time.Second

	// Drop inherited hook variables, so an unset one is really unset.
	env := slices.DeleteFunc(os.Environ(), func(kv string) bool {
		k, _, _ := strings.Cut(kv, "=")
		return slices.Contains(hookEnvVars, k)
	})
	env = append(env, "CLOUDSIGMA_RESTART_PHASE="+phase)
	for k, v := range extraEnv {
		env = append(env, k+"="+v)
	}
	cmd.Env = env

	log.Printf("[INFO] Running %s hook for server %s (%s)", phase, extraEnv["CLOUDSIGMA_SERVER_NAME"], extraEnv["CLOUDSIGMA_SERVER_ID"])
	out, err := cmd.CombinedOutput()
	trimmed := strings.TrimSpace(string(out))
	if trimmed != "" {
		log.Printf("[INFO] %s hook output (%s):\n%s", phase, extraEnv["CLOUDSIGMA_SERVER_NAME"], trimmed)
	}
	if err != nil {
		if trimmed != "" {
			return fmt.Errorf("%s hook failed (%w):\n%s", phase, err, trimmed)
		}
		return fmt.Errorf("%s hook failed: %w", phase, err)
	}
	return nil
}

// restartAfterFailure starts servers an update stopped before it failed, so
// the failure leaves them running their old configuration instead of down.
// It uses its own context: the update's may have expired, which is often why
// it failed. post_restart_command is not run; the circuit breaker has tripped
// and a drained node stays cordoned until someone looks.
func restartAfterFailure(ctx context.Context, client *cloudsigma.Client, serverUUIDs []string, avoidNamePrefix string) diag.Diagnostics {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Minute)
	defer cancel()
	var diags diag.Diagnostics
	for _, id := range serverUUIDs {
		log.Printf("[WARN] Restarting server %s after failed update", id)
		if err := startServer(ctx, client, id, avoidNamePrefix); err != nil {
			diags = append(diags, diag.Errorf("server %s was stopped for this update and could not be restarted: %v", id, err)...)
		}
	}
	return diags
}
