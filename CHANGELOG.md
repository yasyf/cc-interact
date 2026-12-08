# Changelog

All notable changes to this project are documented here.
The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.46.2] - 2026-12-08

### Fixed

- **An agent CLI a Claude session launched is its own window.** A Cursor or Grok `agent` started from a Claude session's shell loads the same Claude plugins, so its SessionStart hook ran `session-record` with the agent's own session id. `procs.ClaudePID` walked past the `agent` process to the Claude session that launched it, and the resolver rebound that session's board to the agent's session id. Anything that then looked the board up by the Claude session's id, such as cc-present's `slack-sync` for a Slack tap, found no board. The ancestor walk now stops at an `agent`, `cursor-agent` or `grok` process, so a process under one is outside any Claude window and rebinds nothing.

## [0.46.1] - 2026-12-07

### Fixed

- **A session on a versioned Claude Code binary is its own window.** Claude Code now runs a `--bg` session as `~/.local/share/claude/versions/<version>` under a pty host launched as `ClaudeCode.app/Contents/MacOS/claude --bg-pty-host`. `procs.IsClaude` matched only a base name of `claude`, so it skipped the session and named the pty host as its window, and cc-slack's tools failed with no session registry entry for the pty host's pid. `procs.IsClaude` now matches an executable under a `claude/versions` directory and never matches a pty host, by its `--bg-pty-host` argument or its `claude bg-pty-host` title.

## [0.45.1] - 2026-11-20

### Changed

- **`store.Open` builds each schema once per process.** The first open of a schema builds it in memory and keeps its `sqlite_schema` fingerprint and a serialized image. A later open verifies against the kept fingerprint, and a new store is written from the image to a temp file and linked into place, so a half-written file never appears at the store path. An existing store opens as before. A test suite that opens hundreds of stores spent most of its CPU rebuilding the schema twice per open.

### Fixed

- The echo example pushes its events under `notifications/claude/channel`. It used `notifications/echo/channel`, which Claude Code drops without an error, so a consumer copying it got a channel that never delivered a tag, as cc-present's did until v0.61.6. The `Deps.ChannelTools` doc names the method Claude Code requires.

## [0.45.0] - 2026-11-16

### Changed

- **No launcher places a build older than the newest one already placed.** Under `ensure.lock`, before it places anything, a launcher reads the high-water mark at `<state dir>/newest-placed-build`. When the mark names a newer release, the launcher gets `ErrIncumbentNewer`, also when no daemon is running or the incumbent is leaving, where the incumbent cannot report its release. Otherwise, it raises the mark to its own release before placing it. A dev build never raises the mark, because every dev build outranks every release. Clients built on 0.44.0 or older still place their own binary, so the rule covers only launchers built on this release or later.

### Added

- `version.IsRelease` reports whether a build string is a release rather than a dev build.

## [0.44.0] - 2026-11-16

### Changed

- **A starting daemon already says which release it is.** `Server.Serve` reports `HealthDetail.RuntimeBuild` before it opens state or runs `BootReconcile`, where it used to report it last. A launcher probing a daemon that is still booting now reads its release, so an older launcher gets `ErrIncumbentNewer` instead of placing its own binary and restarting a newer daemon mid-boot. Launchers already deployed run the same `refuseRollback`, so they stop rolling back too.
- **An upgrade gets the time it needs, and does not start without it.** `Launcher.EnsureCurrent(ctx)`, `Launcher.EnsureCurrentIfRunning(ctx)` and `Launcher.Stop(ctx)` take no timeout, and `daemon.UpgradeTimeout` is removed. A transition runs on `Launcher.TransitionBudget`: the daemon's Shutdown grace (its drain bound and launchd's ExitTimeOut) plus the larger of that grace and the new `BootAllowance` (30s), so daemonkit's eviction can wait out the whole drain and the replacement still has its boot. The transition ignores the caller's cancellation and holds `ensure.lock` until the replacement is Ready or has failed. A caller whose deadline is shorter than the budget gets the new `ErrUpgradeDeferred` before anything drains, and the incumbent keeps serving.
- **A draining daemon exits by itself.** The product's drain stage waits for workers for all but a tenth of its share of the Shutdown budget, then returns an error naming how many are still running. daemonkit settles the stage and the process exits, where a worker that ignored cancellation used to run the stage to its deadline, after which daemonkit abandoned it and parked holding the flock until launchd killed the process.
- **The plugin template's channel server runs the plugin's own binary.** Its `channel` entry ran `{{BINARY_NAME}}` from PATH, which resolves to a copy outside the plugin, such as a Homebrew one, so a plugin update that reached a session before that copy did named a flag the copy rejected, and the server never started. The entry now runs `python3` with a launcher that reads Claude Code's `installed_plugins.json` and execs the newest install's own `bin/{{BINARY_NAME}}`, so the binary always ships with the manifest naming its flags, and the entry still names no plugin version, so a reload keeps the server.

## [0.43.0] - 2026-11-13

### Added

- **A channel server a plugin reload keeps.** Claude Code restarts a plugin's MCP server on reload whenever its config changes, and a `${CLAUDE_PLUGIN_ROOT}` path changes with every version, so a reload used to cut the channel's stream. `channel --no-tools` serves the stream alone, so a plugin runs it from PATH with `CLAUDE_PLUGIN_ROOT` emptied, a config that stays the same across versions, and serves its tools from a second server running the new `tools` command (`cmd.ToolsCmd`). The toolless server re-executes on the newest install in Claude Code's plugin cache that Claude Code has not orphaned, once that install's binary reports a newer release, so its PATH copy never pins a session to an old build. `Deps.Plugin` names the plugin it looks for.
- **A stopped channel server is reconnected.** Claude Code never restarts a stdio server that exits. The toolless server stamps `cc-interact-v1/windows/<claude pid>.beat` every 15 seconds, and the new `channel-check` Stop hook (`cmd.ChannelCheckCmd`), in a session inside Orca whose beat went stale for a minute, starts a detached copy that waits for the prompt to sit idle with an empty draft and types `/mcp reconnect plugin:<plugin>:channel`, at most once every 5 minutes. `cmd.ChannelServer` is the `channel` server name it reconnects.

### Changed

- **A toolless channel server outranks one serving tools.** `daemon.Activity.Attach`, `sse.Backend.Attach` and `consume.StreamSource` carry `toolless`, sent as `toolless=1` on `GET /events`, and a window's stream goes to a toolless process over one serving tools before start times count, so a server that a background agent starts from a plugin config older than the split never takes the stream from the window's toolless one. A channel server serving tools that is outranked keeps serving its tools instead of exiting; a toolless one still exits.

## [0.42.2] - 2026-11-12

### Added

- `procs.IsClaude` is exported, so a consumer that resolves the window of a process other than itself, as a daemon running a client's command does with `procs.FindAncestor(clientPID, procs.IsClaude)`, matches a `--bg` session's `claude bg-spare` process the way `procs.ClaudePID` does, instead of keeping its own copy of the matcher.

## [0.42.1] - 2026-11-11

### Fixed

- **A `--bg` session is its own window.** Claude Code runs a `--bg` session in a process titled `claude bg-spare`, under a `claude bg-pty-host` process and the `claude daemon run` process, so `procs.isClaude` matched only the daemon and every `--bg` session under it resolved to the daemon's pid as its window. Since 0.42.0 a later-started channel server supersedes every earlier one in its window, so each new `--bg` session's channel server made the others' exit. `procs.isClaude` now matches the first space-separated word of the executable's base name, so `procs.ClaudePID` names the session process itself.

### Security

- Builds with Go 1.26.11, which fixes the `net/http` vulnerability GO-2026-6859 that govulncheck reports against Go 1.26.10.

## [0.42.0] - 2026-11-11

### Fixed

- **A window keeps one channel stream: a channel server exits once a later-started one attaches for its window.** The channel command sends its process start time as `started` on `GET /events`. `daemon.Activity.Attach` ends every stream of that consumer in the window from an earlier-started process and answers one from an earlier-started process with 409 Conflict, and the channel command exits on that 409. A server a plugin reload left behind no longer holds a second stream, which made `Activity.Pushed` answer no span and every linked directive arrive twice. A stream that sends no `started`, as servers built before this release do, counts as started at 0.

### Changed

- `sse.Backend.Attach` and `daemon.Activity.Attach` take the connecting process's start time and return a `superseded` channel. `consume.StreamSource.Started` sends it, and `consume.ConsumeEvents` returns `consume.ErrSuperseded` once the daemon answers 409.

## [0.41.1] - 2026-11-10

### Fixed

- **A hook drain skips what the channel pushed even when the hook runs outside the window.** A capt-hook worker runs the agent-inject hook under its own daemon, so the envelope carries no claude pid and the drain never found the window's channel stream or its proof: every linked directive was delivered a second time. The drain now names the window by the subject's binding.
- **Channel proof outlives the daemon, and a recycled pid never inherits it.** `channel-ack` records the acking window in `cc-interact-v1/windows/<claude pid>.proof` as its process start time, and proof is read from there alone, so a restarted daemon keeps it with no new probe, and a pid that another process took reads unproven. Proof no longer lives in `Activity`.
- **A hook drain skips nothing while two windows stream one subject's channel.** The windows share one persisted channel cursor, so `Activity.Pushed` now answers only for the consumer's one connection on the subject, in any window.

## [0.41.0] - 2026-11-09

### Added

- **A top-level directive can carry the event it delivers, so the session gets it once.** `daemon.Server.DirectEvent` queues a top-level directive linked to a logged event's seq. The channel stream withholds that event once the directive is delivered, and a hook drain skips the directive once the window's proven channel has pushed it: the stream resumed below the event, and the channel's persisted cursor has passed it. A directive with no link, and every subagent directive, behaves as before.
- **The store migrates the previous core schema in place.** `store.Open` recognizes a store recorded at the previous core schema with the same consumer DDL, adds `directives.event_seq` and its index, and records the new fingerprint in one transaction, so every consumer keeps its rows. Only core tables migrate; a consumer's own tables stay exact, and any other mismatch still fails or archives as before.

### Changed

- `store.EnqueueDirective` takes the linked event seq, `store.DrainDirectives` takes the span a proven channel pushed, `sse.Backend.Attach` takes the cursor a stream resumes after, and `sse.Config.MuteFrame` is now `MuteFrames`, called once per flush with the whole batch.

## [0.40.6] - 2026-11-09

### Added

- **A channel can resume live instead of replaying its backlog.** `cmd.Deps.ChannelResumesLive` raises the channel cursor to the subject's stream head before each attach, so a channel that starts after days without one pushes only events logged from then on. Reconnects inside one channel process still replay their gap. Set it only when another path delivers what the channel skips; cc-slack sets it because its hook directives carry every top-level event. `consume.StreamHead` reads a subject's stream head and `consume.RaiseCursor` lifts a consumer's persisted cursor.

## [0.40.5] - 2026-11-09

### Added

- **A daemon can withhold a logged event from every named stream.** `daemon.Config.WithholdFrame` reports whether an event no longer reaches any named consumer, such as a message on a watch its session has since ended. The cursor still advances past a withheld frame, so a stream that resumes from an old cursor delivers only what the consumer still wants. cc-slack uses it so a channel that comes back after days replays nothing on watches that ended in between.

## [0.40.4] - 2026-11-08

### Fixed

- **An ensure releases the daemon session it probes with.** `EnsureCurrent` and `EnsureCurrentIfRunning` closed their probe client with the caller's context, which daemonkit refuses to close on when it has no deadline, so every ensure under a deadline-less context kept one session slot until the daemon's idle reclaim. A channel server ensures before each tool call, so one window running about 64 tool calls filled the daemon's 64 slots and every other client on the host was refused with `session capacity exhausted`. The probe now closes on its own five-second bound.

## [0.40.3] - 2026-11-04

### Added

- **A channel tool can carry `_meta`.** `channel.Tool.Meta` is listed as the tool's `_meta` on `tools/list`, so a server can pin one tool with `anthropic/alwaysLoad` instead of every tool it serves.

## [0.40.2] - 2026-11-03

### Fixed

- **A resumed window's channel reaches it again.** A resumed window boots under a
  fresh session id, which its MCP servers keep, while its hooks report the session
  it continues. The channel attached to a subject made for the fresh id and never
  saw the session's events. `session-record` now moves the session's subject onto
  the window and detaches the boot subject, and the channel resolves again and
  streams the session's subject.
- **A caller naming a live window's session leaves that window's pid alone.**
  `Start` used to move the subject onto the caller's pid, so the owner's watches
  depended on the caller staying alive.

## [0.40.1] - 2026-11-03

### Security

- **A DNS-rebinding page can no longer read a daemon through a trusted browser.**
  A no-token admission, by loopback or a trusted peer, now also requires the
  request's `Host` to pass the test an `Origin` passes: `localhost` or a loopback
  address from a loopback peer, or a name `TrustedOrigin` approves. Bearer-token
  callers are unaffected. A `TrustedPeer` with no `TrustedOrigin` now admits no
  one without a token.

## [0.40.0] - 2026-11-03

### Added

- **A resumed channel server shows the client its own tools.** `initialize`
  now advertises `capabilities.tools.listChanged`, and a server built with
  `ServerInfo.Resumed` opens `Serve` with `notifications/tools/list_changed`.
  A consumer that re-executes a newer build on the same stdio after the
  handshake sets it, so the client lists the newer build's tools instead of
  keeping the ones the first process advertised. Claude Code refetches a
  server's tools on that notification only when the server advertised
  `listChanged` at `initialize`.

## [0.39.1] - 2026-10-31

### Fixed

- **An older launcher no longer rolls back a newer daemon.** A launcher that
  probed while another replaced the daemon saw no incumbent and skipped the
  ordering check, so its Ensure put its older build back in place of the
  newer one that had just come up. Two clients of different releases then
  replaced each other's daemon on every call. `EnsureCurrent` and
  `EnsureCurrentIfRunning` now wait for any other ensure of the same daemon
  before they probe, under `<state dir>/locks/ensure.lock`, so the probe reads
  the build the earlier ensure left serving and a newer one refuses with
  `ErrIncumbentNewer`.

## [0.39.0] - 2026-10-27

### Changed

- **Any process running as the same user can connect to a cc-interact
  daemon.** cc-interact builds against the daemonkit release that drops peer
  verification, so a daemon's socket no longer checks a caller's code
  signature, team ID, or user ID. `daemon.Launcher` reads the incumbent's
  health on the client's one connection instead of a separate signed control
  connection, and the business lane reuses that connection. An incumbent that
  speaks the older wire protocol is no longer an error: Ensure stops it with
  SIGTERM and starts this build. Consumers drop `Daemon.Trust` and pass their
  version string to `daemonkit.Stable`. The HTTP plane's bearer token,
  `TrustedPeer`, and `TrustedOrigin` are unchanged.
- Builds against daemonkit 0.35.1 and synckit 0.47.0 with Go 1.26.10.

## [0.38.0] - 2026-10-18

### Added

- `cmd.Deps.ChannelEvent` sets which event types the channel server pushes to
  the agent. The stream cursor still advances past every other type, and a nil
  value pushes all of them, as before. cc-slack registers every subagent, so
  any session that loaded it got `agent.started`, `agent.directed`,
  `agent.delivered`, and `agent.stopped` tags for each subagent it spawned,
  even with no Slack watch open.

## [0.37.2] - 2026-10-15

### Fixed

- A daemon no longer crashes on a presence change that runs after shutdown
  closes its store. Each named SSE consumer's detach scheduled a presence
  debounce, 15s by default, that nothing tracked, so one still pending when
  `Close` set the store to nil dereferenced it in `Append`. cc-present logged
  twelve such SIGSEGVs over three restarts on 2026-10-14 and 2026-10-15. A
  stream's first attach also emitted its connect outside any shutdown
  barrier, so a stream that outlived an abandoned `Drain` could do the same.
  `sse.Server.ClosePresence` stops pending debounces, skips every later
  connect and disconnect, and waits for those already emitting. The daemon's
  `Close` and failed-start settle call it before they close the store, and
  leave the store open if an emission outlasts the stage budget. A
  suppressed disconnect leaves a stale `connected:true` that the consumer
  reconciles at its next boot, as after a crash, and a suppressed connect is
  emitted when the stream reconnects to the next daemon.

## [0.37.1] - 2026-10-12

### Added

- `@cc-interact/react` (0.6.0): `StreamToast` gains `title`, a bold single-line
  heading above the message; `onClick`, which turns the toast body into a
  button that runs the handler and then dismisses the toast; and `durationMs`,
  which overrides the per-kind auto-dismiss budget. `EventStreamConfig.toast`
  now receives the frame's `EventContext` as a second argument, after the frame
  is reduced, so `ctx.queryClient.getQueryData(key)` reads the post-reduce
  cache. Toast messages keep their line breaks and clamp at five lines.

### Fixed

- `@cc-interact/react` (0.6.0): `useOptimisticMutation` rolls its optimistic
  patch back when the mutation fails; a failed post used to stay on screen
  until a refetch or stream echo replaced it. The rollback replays every other
  optimistic patch and stream frame written to the key since, so it removes
  only the failed mutation's change. `onError` runs after the cache is rolled
  back.
- `Launcher.EnsureCurrent` and `EnsureCurrentIfRunning` wait for the daemon's
  one control slot when another command holds it. They used to fail at once
  with `daemon: probe incumbent: wire: session capacity exhausted` whenever
  two commands probed the incumbent together. Builds on daemonkit v0.33.1,
  whose `Client.Control` retries `ErrSessionCapacity` until its deadline.

## [0.37.0] - 2026-10-09

### Added

- `Server.ChannelState` classifies the calling window's channel route to a
  subject as `ChannelActive`, `ChannelPending`, or `ChannelInactive`. A route is
  active only when the window's consumer is attached and its model has run
  `channel-ack`. An attached but unproven route also gets one non-persisted
  `channel.probe` frame (`ProbeEventType`) in that window's stream, so the model
  proves delivery seconds after the op instead of on the next real event. The
  logic moves here from cc-review so cc-slack can share it. Its poll window is
  `2 * ResolvePollCeiling`; cc-review's private 3 s window predated the 5 s
  ceiling.
- `StatusBody.Proven` reports whether the calling window's channel round trip is
  proven. A watcher polls it to end a fallback Monitor once tags flow.

### Fixed

- The SSE plane registers a named consumer's inject queue before it records
  the attachment, so a probe sent as soon as `Activity.Attached` turns true is
  queued instead of dropped.

### Changed

- Build with `toolchain go1.26.9` and `golang.org/x/net` v0.60.0, which fix
  GO-2026-6611, GO-2026-6612, GO-2026-6613, and GO-2026-6617 in `net/http`
  and `x/net` code this module calls.

## [0.36.2] - 2026-10-07

### Fixed

- Captured patches keep `a/` and `b/` headers and repo-relative paths whatever
  your git config sets. `Capture`, `CaptureAt`, `CaptureStack`,
  `DiffRange`, and the git `TreeDiffer` pass `--src-prefix=a/ --dst-prefix=b/
  --no-relative --no-textconv --no-ext-diff --no-color` and override
  `diff.suppressBlankEmpty`. Before, `diff.mnemonicPrefix` produced `c/` and `i/`
  headers, `diff.noprefix` dropped the prefixes, and `diff.relative` cut paths
  down to the working directory, so diff parsers rejected or misplaced the
  files.

## [0.36.1] - 2026-10-07

### Fixed

- `guard-edit` finds the subject in the edited file's scope instead of the
  hook's working directory. The daemon passes the nearest existing directory
  above `file_path` or `notebook_path` through `ScopeResolve`, and falls back to
  the envelope's scope only when the tool input names no file. Before, a
  session whose working directory sat in a repo under review had every edit
  blocked, even in other repos. Edits outside the subject's scope now pass, and
  a `Write` that creates new directories inside it still blocks.

### Added

- `daemon.ToolFilePath` returns the file an `Edit`, `Write`, or `NotebookEdit` input
  names, and `daemon.EditDir` returns the nearest existing directory above it.

## [0.36.0] - 2026-10-07

### Added

- `tailnet.NewServer` builds a daemon that serves its HTTP plane on the
  machine's own tailnet addresses when given a `meshtrust.Provider`. It trusts
  synckit mesh peers and the daemon's own MagicDNS origins, serves TLS and
  plaintext on one port per address, mints a `tailscale cert` under the state
  dir, and binds addresses that appear after boot. A nil provider builds the
  daemon unchanged.
- `Tailnet.URLs` renders the tailnet URLs for a path on the daemon: https on
  the cert domain once minted, else http on the machine label or raw
  addresses. The code moves here from cc-present so cc-review can share it.

## [0.35.4] - 2026-10-06

### Added

- `vcs.DiffRange` diffs two commits in a worktree or bare repository and parses
  the changed files into a `StackSection`. In a blobless partial clone, git
  fetches only the changed files' blobs. `CaptureStack` builds each branch
  section with it.
- `daemon.Server.ViewerConnected` reports whether a browser has an anonymous
  `/events` stream open on a subject. `Activity` counts these streams per
  subject, and `sse.Backend` gains `AttachViewer`, which `handleEvents` calls
  for every stream that names no consumer.

## [0.35.3] - 2026-10-06

### Fixed

- A fresh `Resolver.Start` closes and detaches only the subject bound to its
  exact (session, scope). It had fallen back to the window pid, so a subagent's
  `start --new` under a throwaway session id closed the parent window's open
  review and left the parent's session resolving to the subagent's subject.

## [0.35.2] - 2026-10-01

### Fixed

- `Spec` defaults `Concurrency` to 64. daemonkit's default of 8 business
  sessions filled whenever enough windows had a channel waiting for a subject,
  and CLI calls failed with `wire: session capacity exhausted`.
- A channel waiting for its subject backs off from one resolve poll a second to
  one every `daemon.ResolvePollCeiling` (5s). Each poll is a fresh daemon
  session, so 130 idle windows had been opening 130 sessions a second.
  Presence windows read through `Activity.PolledSince` must exceed the ceiling.

## [0.35.0] - 2026-09-30

### Changed

- Builds on Linux with daemonkit v0.32.0. Every package compiles for
  `GOOS=linux` with `CGO_ENABLED=0`. On Linux,
  `Launcher.EnsureCurrent` starts the daemon through a running
  `daemonkit.Supervise` for its label and refuses with
  `supervise.ErrNoSupervisor` when none runs; the consumer binary owns that
  supervisor. `Launcher.Stop` needs no supervisor: with none running it removes
  the persisted service record itself. Only `ServingSameUser` trust serves on linux: a `ServingSigned`
  spec fails at `Open` with `daemonkit.ErrNoVerifier`.
- `Launcher.Stop` no longer takes down a LaunchAgent plist that lacks
  daemonkit's ownership marker: daemonkit refuses one since v0.25, and every
  plist it has written since v0.21 carries the marker.
- CI runs vet and the race-enabled suite on ubuntu beside macOS.
- Linux trusts processes with the same user ID; use it only in private
  single-user VMs, where every process running as you can control or impersonate
  the daemon.

## [0.34.0] - 2026-09-01

### Added

- `TurnStore.OpenTurnCount`, counting a repo's open turns across every Claude
  window. Two windows chaining from one tree steal each other's attribution, so
  a turn open elsewhere is one of the conditions that forbids the chain.

### Changed

- `TurnStore.CloseOpenTurnsForWindow` returns how many turns it interrupted
  alongside its error. An interrupted turn's edits are unattributed, so a
  caller that just interrupted one snapshots rather than chaining onto the
  previous turn's end tree, and the count is how it knows.
- `Root` and `Backend` walk up from `filepath.EvalSymlinks(cwd)` rather than
  from the directory as handed in — the path git itself sees through getcwd, so
  a symlink escaping one repository into another answers with the repository
  holding the target. A `.git` gitfile whose target is gone now errors here as
  it does there, instead of naming the directory the stale marker sits in.
- `SnapshotTree` and `NewTreeDiffer` absolutize the object store they derive,
  since it reaches the scratch repository as a
  `GIT_ALTERNATE_OBJECT_DIRECTORIES` entry and a relative one resolves against
  the wrong directory. They also defer to `rev-parse --git-path objects`
  whenever `GIT_DIR`, `GIT_COMMON_DIR`, `GIT_OBJECT_DIRECTORY`, or
  `GIT_WORK_TREE` moves the store out from under the on-disk layout.

### Removed

- `TurnStore.LatestOpenTurnBefore`, added in v0.33.0 and never consumed. It
  scoped `LatestOpenTurn` to turns started at or before a given instant, for an
  asynchronous stop hook closing the turn it was stamped in; the design that
  landed keeps its stop hook synchronous and has no use for it.

## [0.33.0] - 2026-09-01

### Added

- `vcs.Backend`, naming the version-control system managing a directory
  ("git" or "jj") off the same subprocess-free walk `Root` uses. A consumer
  that records a turn without snapshotting still has to stamp the backend the
  eventual diff will be read with.
- `TurnStore.LatestClosedTurn` and `TurnStore.LatestOpenTurnBefore`. The first
  returns a repo's newest turn carrying a closing tree within an attribution
  window, so a following turn can chain its start tree onto that tip instead of
  taking a snapshot; the second scopes `LatestOpenTurn` to turns that started at
  or before a caller-supplied instant, so an asynchronous stop hook closes the
  turn it was stamped in rather than one opened while it was in flight.

### Changed

- `vcs.Root` resolves a git working tree off the filesystem —
  `filepath.EvalSymlinks` over the directory holding `.git` — instead of
  spawning `git rev-parse --show-toplevel`. Under an EDR that charges ~265 ms
  per exec, a call that sits on a hook's critical path is worth the walk. The
  result is unchanged for every working tree, physical path and all; it
  diverges only where no working tree contains the directory, so a bare
  repository or a `GIT_DIR`/`GIT_WORK_TREE` override now reports the directory
  the marker sits in.
- `SnapshotTree` and `NewTreeDiffer` derive the repository's object store from
  the filesystem, following a worktree or submodule gitfile and then its
  `commondir`, and fall back to `rev-parse --git-path objects` only when that
  yields no directory. A warm snapshot is down to two git commands, `add -A`
  and `write-tree`.

### Removed

- `daemon.ErrLegacyDaemon`, and the pre-0.21 daemon detection behind it. A
  v0.21 launcher probes the label-derived endpoint, so `EnsureCurrentIfRunning`
  used to stat `Paths.SocketPath()` on absence and name a daemon still
  listening where v0.20 put one. Every upgrade is a clean reinstall, so no
  install predating that move survives and the branch could only ever be dead.
  Absence reads as plain `ErrNoPeer`, and `status` reports it as not running.

## [0.32.1] - 2026-08-16

### Fixed

- `stop` left its LaunchAgent installed. `Launcher.Stop` reused the
  Program-bearing identity `Ensure` converges on, so daemonkit's absence proof
  resolved `~/.daemonkit/bin/<label>` — a copy only `Ensure` ever places. On a
  machine that never ensured this era the resolve failed, `Stop` returned
  before the removal, and the surviving plist relaunched the daemon. Stop now
  runs through a `daemonkit.Daemon` that states no `Program`, which is
  daemonkit's own contract for the verb: it renders no LaunchAgent and places
  nothing.

### Changed

- Pin daemonkit v0.21.4. v0.21.2 splits Stop's observation off launchd state
  and holds its inventory gate vacuously for an unstated `Program`; on v0.21.1
  the same call panicked.
- Build with `toolchain go1.26.6`. Five standard-library advisories land in
  code this module actually calls — `http.Server.Serve`, `http.Client.Do`,
  `asn1.Unmarshal` under `daemonkit.Client.Control` — and all five are fixed in
  go1.26.6. The `go` directive stays at 1.26.5, so consumers are not forced up.

## [0.32.0] - 2026-08-03

### Added

- A rollback guard on the upgrade path. daemonkit converges on an executable
  digest, which proves two builds differ but never which came first, so an
  older binary's `EnsureCurrent` used to put itself back in a newer daemon's
  place with nothing marking the downgrade. The daemon now publishes its release as its daemonkit product
  report (`daemon.HealthDetail`, carried verbatim in `Health.Detail`), the
  launcher reads it back off the control lane, and an incumbent whose release
  is newer refuses with `daemon.ErrIncumbentNewer`. Only a proven rollback
  refuses: a report that is absent, unreadable, or names no release orders
  nothing, so a daemon from before the channel existed still upgrades.
- `daemon.ErrLegacyDaemon`. A pre-0.21 daemon listens on
  `Paths.SocketPath()` while a v0.21 launcher probes the label-derived
  endpoint, so it used to read as simple absence and hooks skipped the upgrade
  in silence. `EnsureCurrentIfRunning` now stats the legacy socket before
  reporting `ErrNoPeer` and names what it finds; `status` reports it as running
  and points at the verb that retires it. Nothing in this build speaks the old
  wire era, so the socket file is the whole of the evidence available.

### Changed

- Pin daemonkit v0.21.1. Ten daemonkit packages are gone, so the daemon half is
  a refactor rather than a version bump. One `daemonkit.Daemon` value now
  carries the whole identity — label, program, args, schema, trust lanes,
  restart policy, frame size — and both halves read it: `daemon.Spec(d)` stamps
  cc-interact's wire schema, its frame default, and `RestartAlways` onto a
  consumer's identity, `Config.Daemon` replaces `Config.WireBuild`,
  `Config.TrustPolicy`, `Config.Roles`, and `Config.MaxFrameBytes`, and
  `Launcher.Daemon` replaces `Launcher.WireBuild`, `.Agent`, and `.Roles`.
  `Launcher.Paths` and `Launcher.RuntimeBuild` survive the collapse and are
  now required, because the launcher half has two questions the identity alone
  cannot answer: where a pre-0.21 daemon left its socket, and which release
  this build is when ordering itself against a running one. Both take the same
  value the serving half already reads from `Config`.
- `daemon.NewClient(daemonkit.Daemon)` replaces
  `daemon.NewClient(ctx, daemon.ClientConfig)`, and `Launcher.NewClient()`
  drops its context parameter. Both refuse an identity whose schema set is not
  exactly cc-interact's wire build. The lane verifies the accepting process's
  kernel-held code identity against `Trust.Serving` on every session
  acquisition, before the handshake is written.
- `daemon.ErrNoPeer` is an alias of `daemonkit.ErrAbsent`, so `errors.Is`
  against either sentinel matches.
- `HandlerCtx.Peer` and `HandlerCtx.WireBuild` become `HandlerCtx.Caller`
  (`daemonkit.Caller`: the peer's PID and UID).
- The wire schema identity revs — the runtime-health route left
  `interaction.schema.json` — so a client and a daemon of different builds no
  longer speak to each other.
- `Config.Daemon.MaxFrame` is sized from the guard-edit payload rather than set
  to it: a session base64s its body beside a 4 KiB envelope reserve, so a frame
  set to 64 MiB carried only ~48 MiB and the gate silently stopped seeing whole
  Write payloads above that. `daemonkit.MaxDetail` pins the real ceiling in the
  suite.
- `Server.Dispatch`, the consumer HTTP bridge, is refused until the product is
  ready — state open, boot reconciliation done, HTTP bound — and once the drain
  begins; an admitted request holds the drain open until its handler returns,
  so it can no longer outlive settlement and reach a closed store.
- `Launcher.Stop` is `daemonkit.Client.Stop`, so the drain, the departure
  proof, and the LaunchAgent removal all run under the same start lock
  `Ensure` holds. An ensure racing a stop can no longer re-apply the agent the
  stop just removed, nor lose its own replacement to it. Two things follow:
  a v0.20-era markerless plist comes down through daemonkit's own legacy
  fallback rather than refusing with `launchd.ErrNotOwned`, and the
  postcondition is uniform — nothing serving, no agent — so stopping an
  already stopped daemon succeeds and `stop` reports `daemon: stopped` where
  it used to report `daemon: not running`. That is not a cosmetic change: on a
  machine upgraded from v0.20 the second case is exactly the one that still
  has an agent to take down.
- `Launcher.EnsureCurrentIfRunning` treats an incumbent that is already
  leaving as present rather than as a failure, handing it to `Ensure`'s
  drain-observation ladder.
- `store` and `consume` write through `daemonkit/durable` — `durable.WriteFile`
  for the SSE cursor, `durable.AcquireLock` for the store-archive lock.
- CI's Go job runs on macos-latest: daemonkit v0.21 ships no `!darwin` stubs,
  so the daemon half no longer compiles on a linux runner. The React client
  build stays on linux, and govulncheck runs there cross-targeting
  darwin/arm64.

### Removed

- `daemon.Roles`, `daemon.RuntimeHealth`, `daemon.RuntimeStateStarting`,
  `daemon.OpRuntimeHealth`, and `Client.RuntimeHealth`. Lifecycle observation
  is daemonkit's control lane (`daemonkit.Client.Control`, `.Settle`), not a
  cc-interact business op.
- `daemon.ClientConfig`, `daemon.CallError`, and `daemon.ErrClientClosed`. A
  reply this build cannot decode is `daemon.ErrMalformedReply`; a lane that
  will not acquire another session is `daemonkit.ErrLaneClosed`.
- Trust roles. Business, lifecycle, and stop-control roles collapse into
  `Daemon.Trust` (`Serving`, `Control`, `Business`), and every consumer states
  a serving posture explicitly — `ServingSigned(requirement)` or the named
  waiver `ServingSameUser()`. There is no default.

## [0.31.1] - 2026-07-27

### Changed

- Pin daemonkit v0.20.9 so helper installs resolve the real home directory and
  survive Homebrew postinstall's sandboxed temp HOME, a launchctl exit 5 is no
  longer retried as transient, and recovery-mode reconcile clears self-wedged
  installs.

## [0.31.0] - 2026-07-24

### Added

- `sse.StaticHandler` takes optional SPA route prefixes: a path whose first
  segment is registered always falls back to index.html, so deep links whose
  slug contains a dot no longer 404 as missing assets.

## [0.30.1] - 2026-07-24

### Changed

- Pin daemonkit v0.19.1 so a terminalized worker claim tears down the owning
  daemon runtime instead of leaving an unusable process alive.

## [0.30.0] - 2026-07-24

### Changed

- Pin daemonkit v0.18.0 and dispatch its mandatory trust-verifier child before
  command parsing in the executable and test binaries that own daemon runtimes.

## [0.29.0] - 2026-07-24

### Changed

- Pin daemonkit v0.17.4 for settled terminal acknowledgements during runtime
  drain.
- Preserve post-send failure coverage with an actual abrupt socket disconnect
  instead of treating graceful runtime shutdown as transport failure.

## [0.28.0] - 2026-07-24

### Changed

- The in-process `Server.Dispatch` bridge acquires and releases the exact ready
  publication around every product request.

## [0.27.0] - 2026-07-24

### Changed

- Business wire handlers resolve the exact resource graph pinned by their
  daemonkit admission instead of using the server captured during registration.
- Pinned daemon lifecycle, publication, process ownership, and wire runtime to
  daemonkit v0.17.2.

## [0.26.0] - 2026-07-24

### Changed

- Pinned daemonkit v0.16.0.

## [0.25.0] - 2026-07-24

### Added

- `vcs.DetectStack` reports whether a working copy sits on a Graphite-tracked
  branch of a plain git repository, and `vcs.CaptureStack` snapshots the whole
  stack as ordered per-branch sections (`vcs.StackSnapshot`/`vcs.StackSection`) —
  trunk-most first, each branch diffed against its parent's live fork point, with
  a trailing pending section for a dirty working tree. Branch parentage is read
  from gt's `.graphite_metadata.db` (SQLite), opened read-only and querying only
  `branch_name`/`parent_branch_name`, so schema migrations that add columns don't
  break the read and the stale-able `parent_branch_revision` is never consulted;
  every ref is re-resolved from the live stack, so a no-op restack yields
  byte-identical section patches. A jj-colocated repo, a detached or trunk
  checkout, a repo with no metadata db, or an untracked branch are all "not
  stacked"; an empty stack with a clean tree is `ErrNoChanges`.

## [0.24.0] - 2026-07-23

### Changed

- Pinned the daemon lifecycle, process ownership, and wire runtime to daemonkit v0.15.0.

## [0.23.0] - 2026-07-23

### Changed

- Hard-cut daemon lifecycle onto daemonkit's exact service convergence, signed peer roles,
  readiness, and receipt-authenticated replacement runtime.

## [0.22.0] - 2026-07-23

### Added

- `store.Open` takes an opt-in `store.WithUnsupportedSchema(store.ArchiveUnsupportedSchema)`
  option, threaded through `daemon.Config.UnsupportedSchema`. On a definitive
  `store.ErrUnsupportedSchema` mismatch (a foreign `user_version`, recorded
  fingerprint, or live `sqlite_schema`) it renames the wedged database and its
  `-wal`/`-shm` sidecars to `<name>.<fingerprint>.<timestamp>.bak`, opens a fresh
  store, and logs one warning, ending the activation crash-loop a drifted store
  would otherwise cause. Transient failures (a locked, I/O-erroring, or
  permission-denied store) always propagate instead of archiving a healthy store,
  and concurrent openers single-flight the reset behind a per-store advisory lock
  so exactly one backup is taken and every loser rides the fresh store. The
  default still fails closed and leaves the store on disk.

## [0.21.0] - 2026-07-23

### Changed

- Re-rendered the guides from cc-skills.

## [0.20.0] - 2026-07-23

### Changed

- Pinned daemonkit v0.9.

## [0.19.0] - 2026-07-23

### Changed

- Store startup now fingerprints the complete live v1 `sqlite_schema` object
  set and normalized definitions, rejecting extra, missing, or altered objects
  even when the recorded schema marker is unchanged.

## [0.18.1] - 2026-07-23

### Fixed

- Stop-control integration fixtures now reap target processes concurrently,
  matching production `proc.Spawn` ownership and preventing Linux `/proc`
  zombies from deadlocking process-settlement assertions.

## [0.18.0] - 2026-07-23

### Added

- `daemon.RuntimeHealth` exposes the exact `RuntimeBuild`, `RuntimeProtocol`,
  PID, opaque `ProcessGeneration`, readiness, state, draining state, and busy
  state through the namespaced `cc-interact.runtime.health` observation.
- `daemon.WireBuild` is generated from the canonical shared interaction schema
  and verified against its SHA-256 fingerprint.
- `Launcher.Stop` delegates protected shutdown to a hidden exact-role control
  child and succeeds only after the endpoint and captured process identity are
  gone.

### Changed

- Daemon composition now separates the generated `WireBuild` schema identity
  from the release-specific `RuntimeBuild` used for readiness and convergence.
- Derived SQLite and cursor state now lives only under the exact
  `cc-interact-v1` namespace; pre-v1 state is ignored.
- The store requires `user_version = 1` and the exact core-plus-consumer schema
  fingerprint. Consumers declare exact schema DDL through `StoreSchema`; the
  migration callback and compatibility DDL are removed.
- Process cursor seeding no longer reads the unscoped base cursor.

### Removed

- Ordinary clients no longer accept protected-runtime identity or expose
  shutdown control methods; they carry business operations only.
- Ambiguous `BusinessBuild`, `Build`, `Protocol`, and `RuntimeGeneration`
  surfaces are removed in favor of exact wire, runtime, and process identities.

## [0.14.0] - 2026-07-20

### Added
- `daemon.StatusBody.Consumers` exposes live connection counts by consumer, and
  `status` prints the aggregate as `watchers: N`.

### Changed
- The daemon lifecycle rides the daemonkit runtime: lifecycle release is
  separated from the business wire, as a hard cut with no compatibility shim.
- Each `watch` process keeps its own `watch-<pid>` cursor, seeded from the
  furthest sibling cursor before cursors belonging to dead processes are
  garbage-collected.

### Fixed
- Concurrent watchers no longer race through a shared cursor temporary file.
- Cursor persistence failures warn instead of killing an otherwise healthy
  stream.
- A fatal persistence error coinciding with a terminal event is no longer
  silently discarded.

## [0.13.0] - 2026-07-20

### Added
- `daemon`: event-to-mailbox subscriptions and presence-aware consumer muting.

## [0.12.0] - 2026-07-19

### Added
- `daemon`: runtime HTTP listeners. `Server.AddHTTPListener` serves the daemon's
  mux on an additional listener after startup — refusing tokenless+untrusted
  exposure, pre-start calls, and adds racing shutdown — and republishes the
  `http.json` handshake (now written atomically) with the new address before
  serving; `Server.HTTPExtraAddrs` returns the live extra addresses. Legs are
  never pruned: a listener whose address vanished is inert, since auth is
  per-request.

### Changed
- `sse`: the static handler's SPA fallback is scoped — an embed miss serves
  `index.html` only for client-route-shaped paths (extensionless, not under
  `assets/`); any other miss is an honest 404 instead of a 200 HTML shell
  masquerading as the requested asset.
- `daemon`: control-socket request frames are capped at 64 MiB
  (`Config.MaxFrameBytes` overrides). An oversized `guard-edit` request stays
  fail-open — the hook logs `frame-too-large` with the frame size and allows
  the edit.
- `daemon`: socket takeover orders stamped development builds, so a newer dev
  binary replaces an older stamped dev daemon instead of deferring to it.

### Fixed
- `daemon`: takeover of a strictly older holder revalidates the incumbent's
  PID and start time before escalating to SIGKILL, and waits (bounded) for the
  evicted process to exit before rebinding, so a recycled PID is never killed
  and a dying predecessor cannot clobber the successor's HTTP handshake.
- `daemon`: SSE streams drain on shutdown — new streams are refused with 503
  once draining starts, and admitted streams settle before the store closes.
  Previously a late-releasing stream could observe a closed store.
- `daemon`: control-socket cleanup and binding are serialized across
  concurrent starters via a held-for-life lock on the socket bind, so a losing
  daemon can no longer remove the live daemon's socket.

### Security
- `daemon`: tokenless trusted-peer HTTP streams are re-authorized for their
  whole life, not just at accept. `authHandler` re-runs the `TrustedPeer` +
  Origin verdict every 15s (half the mesh trust cache's 30s TTL) for each live
  stream it admitted tokenless, and cancels the request when the peer stops
  being trusted — so registry-only revocation now closes an open `/events` SSE
  stream within roughly one TTL instead of never. Loopback and bearer-token
  streams are untouched; those verdicts do not expire.
- `daemon`: control-socket peers whose UID differs from the daemon's effective
  UID are refused with `untrusted peer`.

## [0.11.0] - 2026-07-18

### Added
- `procs`: the window-identity resolution consumers previously hand-rolled —
  `ClaudePID` (the memoized nearest-claude-ancestor walk from `os.Getppid()`),
  `LiveClaude` (pid liveness with argv re-verification, so a pid recycled to a
  non-claude process reads dead), and `FindAncestor` (the general parent-chain
  walk). Hoisted from
  cc-review's `internal/procs`; the `cmd.Deps.ClaudePID`/`WindowAlive` doc
  comments now cite it in-repo. Adds `github.com/shirou/gopsutil/v4` (cgo-free)
  as a direct dependency.

### Changed
- `plugin-template/render.sh` rejects token values containing `"` upfront; a
  quote previously rendered an invalid `plugin.json` silently.

### Removed
- `plugin-template/render.sh`: the canonical-installer machinery — the
  render-time fetch of cc-skills' retired repo-bootstrap template (tier chain,
  `CC_SKILLS_REF` pin, provenance stamp), the `--sync-scripts` mode, and the
  `BREW_PACKAGE`/`BINARY_VERSION_MODE` vars. Plugins now declare
  `scripts/install-binary.sh` as a cc-guides fragment layout
  (`cc-skills:install-binary-pinned`/`-latest`), rendered by `cc-guides render`
  and kept current by the daily CI re-render; `render.sh` is tree copy plus
  `{{VAR}}` substitution only.

### Security
- `daemon`: the no-token Origin gate accepts a `localhost`/loopback-IP Origin
  only when the TCP peer is itself loopback. Previously a `TrustedPeer`
  connection presenting `Origin: http://localhost:<port>` bypassed the
  `TrustedOrigin` check, letting a page served on a trusted peer's own
  localhost CSRF the daemon's tokenless endpoints. A loopback Origin from a
  non-loopback peer now falls through to `TrustedOrigin` and the bearer token,
  and is refused absent both.

## [0.10.0] - 2026-07-17

### Added
- `channelsetup`: the channel-approval flow every plugin consumer previously
  hand-rolled — `Plugin` identity (`ChannelID`, `Source`), the managed-settings
  allowlist merge (`MergeManaged`, strict `ManagedHasEntry`), the
  injection-proof macOS admin apply (`ApplyManagedViaAdmin`), and the exported
  `Offer` state machine behind the first-run approval offer.
- `cmd.SetupChannelsCmd`: the hidden `setup-channels` subcommand
  (`--check`/`--apply`/`--decline`) consumers previously re-implemented;
  `--check` prints `{"offer":bool,"reason":string}`.
- `paths.Paths.ChannelSetupMarkerPath`: the `channels-setup.json` offer marker
  under the consumer state dir.
- `channel.Instructions` and `channel.ReceiveProtocol`: the shared
  channel-instructions and tri-state receive-protocol prose templates.

## [0.9.0] - 2026-07-16

### Added
- `daemon.Config.TrustedPeer` — a third acceptance path beside the loopback
  bypass and the bearer token: a non-loopback TCP peer whose (Unmap()ed) IP the
  hook approves passes without a token, under the same Origin gate as the
  loopback bypass. With the hook set, `New` permits a non-loopback bind and
  extra listeners without an `HTTPToken`; untrusted peers still get 401, so the
  plane never serves an off-host request unauthenticated. nil hooks preserve
  prior behavior exactly.
- `daemon.Config.TrustedOrigin` — widens the anti-CSRF Origin gate on the
  no-token bypasses to hosts the daemon is itself served under (its MagicDNS
  name, its own tailnet IPs). Approve only the daemon's own advertised names,
  never peer names.

## [0.8.0] - 2026-07-16

### Added
- `daemon.Server.Dispatch` — exports the socket conn loop's op-table chokepoint
  for consumer-mounted HTTP bridges, which stamp `Session`, `ClaudePID`, and
  `Scope` themselves before answering an `Envelope` directly.

## [0.7.1] - 2026-07-15

### Fixed
- `daemon`: every `Server.Serve` return path now cancels the serve context,
  drains its wait group, then closes the store, so startup failures cannot race
  background or connection-handler writes against store teardown.

## [0.7.0] - 2026-07-14

### Added
- `daemon.Config.ExtraHTTPListeners` — listener factories called once at HTTP
  start, each serving the same composed, auth-guarded handler as the primary
  bind (e.g. a TLS listener with certs from `tailscale cert`). A factory error
  fails startup, and one graceful shutdown drains every listener. The loopback
  token bypass stays per-connection (judged by peer address), so `New` refuses
  extra listeners with no `HTTPToken` (`ErrUnauthenticatedBind`).
- `daemon.Config.PublicHandler` — serves every request no mux route matches
  outside the auth guard, so a consumer's static SPA shell (index.html, assets,
  service worker) is fetchable before a remote browser holds the token. Routes
  mounted on the mux keep the full bearer/loopback semantics.
- `daemon.HTTPInfo.ExtraAddrs` — the handshake now records each extra
  listener's bound address, so a pairing CLI can verify a leg is actually
  served before advertising it.
- `daemon.Server.Background(fn)` — runs consumer fan-out on the daemon
  lifecycle: `fn` receives the serve context (cancelled at shutdown) and
  `Serve` drains it before closing the store.

### Fixed
- `vcs`: snapshot diffs now pass `--no-ext-diff`, so a `diff.external` tool in
  the user's git config (difftastic, delta) no longer replaces the parseable
  patch with its own output, which emptied the snapshot's file list.
- `daemon`: the `OnHTTPStart` hook now runs on the wait group, so `Serve`
  awaits its return after the serve context is cancelled. A hook that releases
  a resource on `ctx.Done()` — mDNS goodbye packets — no longer races the
  process exit, so a restart or shutdown withdraws the advertisement instead of
  leaving a stale record.

### Security
- The loopback auth bypass now also requires a loopback `Origin` (absent, an
  IP loopback, or `localhost`), closing a CSRF hole where a foreign page could
  send no-cors mutations to `127.0.0.1` through a local browser. An empty
  token no longer disables the check entirely — it fails closed to the
  loopback bypass alone.

## [0.6.0] - 2026-07-10

### Added
- `daemon.Config` gains three HTTP-plane knobs. `BindAddr` sets the address the
  listener binds — empty keeps the loopback-only `127.0.0.1` default, `0.0.0.0`
  exposes the plane to the LAN. `HTTPToken`, when set, requires every
  non-loopback request to carry `Authorization: Bearer <token>` (or the
  `?token=` query fallback that browser `EventSource` needs, since it cannot set
  headers); loopback always bypasses, and the token is compared in constant
  time. `OnHTTPStart(ctx, port)` fires once the plane is bound and its handshake
  published, so a consumer can hook mDNS advertising. `daemon.HTTPInfo` gains a
  `bind` field carrying the effective bind address.

## [0.5.0] - 2026-07-10

### Added
- `@cc-interact/react` (0.5.0): `ToastStack` — floating top-right toast column
  replacing the full-bleed `NotificationsBar` band. Auto-dismisses per kind
  (info 5s / warn 8s / error 10s), pauses on hover, shows the last four, uses
  `role=alert` for errors. `StreamToast.kind` is now the exported `ToastKind`
  union. `EventStreamValue` gains `caughtUp` (latched once the SSE replay
  flushes, so consumers can gate a loading skeleton) and `notify(toast)` (raise
  a toast from non-stream code, e.g. mutation failures).
  `OptimisticMutationConfig` gains `onError` so consumers can surface failed
  posts, and `scope` — mutations sharing a scope run serially in dispatch
  order, so the daemon's append order matches the user's action order.
  `base.css` gains the design-system tokens: modular type scale,
  `--leading-snug`, elevation ladder `--shadow-1/2/3` + `--shadow-up`, motion
  tokens `--dur-1/2/3` + `--ease-out`/`--ease-in-out`, `--surface-raised`,
  `--content-width`, a unified `:focus-visible` ring, and a global
  `prefers-reduced-motion` guard.

- `@cc-interact/react` (0.4.0): `CollapsedGroup` — a presentational collapsible
  group whose header button toggles a body that mounts only while expanded
  (collapsed content is unmounted, not hidden). It publishes a cooperative
  read-only signal through React context that interactive descendants read via
  the exported `useGroupReadOnly` hook (`false` outside any group), so a
  read-only group dims its body via `.cc-group-readonly` without the `inert`
  attribute — nested toggles inside an expanded read-only group keep working.
  Ships minimal `.cc-group` chrome in `base.css`.

### Changed
- `plugin-template/render.sh` renders `scripts/install-binary.sh` from the
  canonical template owned by cc-skills' repo-bootstrap skill, resolved through
  a tiered fetch (local sibling checkout, then the live marketplace clone,
  then a raw fetch pinned to `CC_SKILLS_REF`) and stamped with the source commit
  (`# canonical: cc-skills/plugins/repo-bootstrap@<sha>`). New required
  `BREW_PACKAGE` var and optional `BINARY_VERSION_MODE` (`pinned`/`latest`).
  A new `--sync-scripts <plugin-dir>` mode re-fetches the canonical template
  and re-renders only the installer into an existing plugin, reading token
  values from its rendered copy and `plugin.json`; the run is idempotent.

### Fixed
- `plugin-template/render.sh` substitutes values containing `&` or `\`
  literally; previously sed replacement specials silently corrupted rendered
  files.

### Removed
- `@cc-interact/react` (0.5.0): `NotificationsBar`, `NotificationsBarProps`,
  and `AppShellProps.notifications` — the band had no consumers; toasts render
  as an `AppShell` sibling via `ToastStack`.
- `plugin-template/scripts/install-binary.sh` — the template consumes the
  canonical installer instead of owning a copy. Rendered plugins now get the
  brew-first, sha256-verified, dev-build-safe installer whose `bin/<name>` is
  only ever a symlink.

## [0.1.9] - 2026-07-02

### Changed
- **Breaking:** `daemon.Config.ScopeResolve` is now
  `func(ctx context.Context, raw string) string` — no error. Scope resolution
  is canonicalization, not authorization: the resolver returns the raw value
  when there is no canonical form (cc-review: `vcs.Root`, falling back to the
  cwd as given outside a repo). A fallback scope matches no subject, so every
  core degradation falls out of resolution itself — guard-edit allows,
  session-record no-ops, status reports bare liveness. One behavior change:
  `resolve` outside any canonical scope now returns OK with no subject instead
  of erroring, so a stream consumer there waits rather than failing loudly.

### Removed
- `daemon.Server.RegisterScopeOptional` and per-op scope policy — introduced in
  0.1.8, superseded before any consumer shipped on it. With a resolver that
  cannot fail there is no policy dimension left; every op registers via
  `Register`. The 0.1.8 registry unification (core ops as ordinary
  registrations, `reserved` = health/shutdown) stays.

## [0.1.8] - 2026-07-02

### Added
- `daemon.Server.RegisterScopeOptional`: register a domain op that also serves
  requests from outside any resolvable scope — the handler sees `Scope == ""`.
  For ops that span scopes (listings, cross-scope repair), which previously had
  no way to run outside a repo: dispatch hard-errored on the failed
  `ScopeResolve` with no consumer hook.

### Changed
- `daemon`: scope policy is a per-op registration property, not dispatch
  hardcoding. The core subject ops are ordinary registrations made in `New` —
  `session-record`, `guard-edit`, `status`, and `channel-ack` scope-optional,
  `resolve` scope-required — and their unresolvable-scope degradation (guard-edit
  allows, session-record no-ops, status reports bare liveness) now falls out of
  each handler resolving no subject for an empty scope, replacing dispatch's
  hardcoded per-op switch. Behavior is unchanged; `reserved` shrinks to
  `health`/`shutdown` (the pre-protocol ops), and re-registering a core op
  panics as a duplicate.

## [0.1.7] - 2026-07-02

### Removed
- `subject`: scope-wide subject **adoption**. `Resolver.Start`/`Rebind` no longer
  fall back to `FindAdoptableByScope`, `Resolver.Peek` is gone, and the `Store`
  interface drops `FindAdoptableByScope`. A window now resolves only its **own**
  subject — by session id, then by window pid — and never takes over a review
  another window opened. This makes cross-session mis-routing impossible by
  construction, superseding the v0.1.6 interim whose `Held` grace only narrowed
  the race.
- `subject.Policy.Held` and `daemon.Config.WindowAlive` (with the server's `held`
  predicate and `heldGrace`): liveness no longer gates ownership, so they have no
  callers. `NewSubjectStore` drops its `activeStatuses` argument. `Config.ActiveStatuses`
  remains — it still feeds `Policy.Active`, which gates resuming a pid-latest
  subject across session rotation.

### Changed
- A resume that rotates *both* the session id and the pid (rare) now creates a
  fresh subject instead of adopting the scope's newest open review.

## [0.1.6] - 2026-07-01

### Fixed
- `subject`: `Resolver.Rebind` (run on every session start) no longer adopts a
  subject owned by another window. It fell through to `FindAdoptableByScope` and
  could rebind a second live window's open review onto the rotating session when
  the owner was momentarily unheld — e.g. mid `--resume`, its pid already dead but
  its channel only just dropped — so two windows sharing a scope resolved the same
  subject and the human's review input routed to the wrong session. Rebind now only
  rebinds the window's own subject (rotated session id, else pid); adopting a dead
  window's orphan stays the job of an explicit `Start`.
- `daemon`: `Policy.Held` now treats a subject whose channel dropped within a new
  `heldGrace` (45s) as still held, closing the `--resume` gap where an explicit
  `Start` could otherwise steal a merely-restarting window's review. `attachGrace`
  (10s) is retained for status/`ConsumerConnected` reporting.

## [0.1.5] - 2026-07-01

### Removed
- `channel`: the eager `channel.hello` push at attach. Every delivered channel tag
  wakes the agent, so an unsolicited handshake burned a thinking turn in each idle
  session that attached to an existing subject. The channel is now silent until the
  subject's first real event — or until the daemon solicits a frame via `Inject`.

### Added
- `sse`: `(*Server).Inject` and the daemon passthrough `(*daemon.Server).InjectEvent` —
  write a one-shot, non-persisted frame to exactly one window's named consumer stream
  (keyed subject + consumer + pid). The frame carries no SSE id, so the consumer's
  cursor never advances and a reconnect can never replay it. Built for solicited
  delivery probes: a consumer's start op can prove the channel round trip on demand
  instead of pushing an unsolicited hello at attach.

## [0.1.4] - 2026-06-17

### Added
- `channel`: `ServerInfo.Instructions` is returned as the MCP `initialize` result's top-level `instructions`, so a consumer gives the agent always-present guidance (e.g. that `channel.hello` is a silent handshake). `Deps.ChannelTools` now returns this instructions string alongside the tools and notify method.

### Changed
- `channel`: the eager `channel.hello` tag carries a `note` ("system handshake; no reply needed") so an agent reading the raw payload does not mistake the attach handshake for a user request.

## [0.1.0] - 2026-06-16

### Added
- Initial release of the domain-agnostic agent ⟷ daemon ⟷ web framework, extracted from cc-review.
- Go core: `paths`, `event`, `subject` (rotation/adopt resolver), `store` (SQLite + subject CAS + gap-free event log), `consume`, `sse` (required `/events` plane + opt-in `StaticHandler`), `daemon` (generic envelope/registry, core ops, lazy lifecycle + eviction, edit-gate, presence), `channel` (MCP stdio server + `StreamEvents` + connectivity), `cmd` (reusable cobra), `version`.
- Optional `vcs` module: git/jj snapshot + turn capture.
- Opt-in `@cc-interact/react` npm package (Vite library mode): `createEventStream`, query primitives, app shell, theme/layout base CSS.
- `plugin-template/` scaffold and a headless `examples/echo` consumer.

[Unreleased]: https://github.com/yasyf/cc-interact/compare/v0.39.1...HEAD
[0.39.1]: https://github.com/yasyf/cc-interact/compare/v0.39.0...v0.39.1
[0.39.0]: https://github.com/yasyf/cc-interact/compare/v0.38.0...v0.39.0
[0.38.0]: https://github.com/yasyf/cc-interact/compare/v0.37.2...v0.38.0
[0.37.2]: https://github.com/yasyf/cc-interact/compare/v0.37.1...v0.37.2
[0.37.1]: https://github.com/yasyf/cc-interact/compare/v0.37.0...v0.37.1
[0.34.0]: https://github.com/yasyf/cc-interact/compare/v0.33.0...v0.34.0
[0.33.0]: https://github.com/yasyf/cc-interact/compare/v0.32.1...v0.33.0
[0.32.1]: https://github.com/yasyf/cc-interact/compare/v0.32.0...v0.32.1
[0.32.0]: https://github.com/yasyf/cc-interact/compare/v0.31.1...v0.32.0
[0.31.1]: https://github.com/yasyf/cc-interact/compare/v0.31.0...v0.31.1
[0.31.0]: https://github.com/yasyf/cc-interact/compare/v0.30.1...v0.31.0
[0.30.1]: https://github.com/yasyf/cc-interact/compare/v0.30.0...v0.30.1
[0.30.0]: https://github.com/yasyf/cc-interact/compare/v0.29.0...v0.30.0
[0.29.0]: https://github.com/yasyf/cc-interact/compare/v0.28.0...v0.29.0
[0.28.0]: https://github.com/yasyf/cc-interact/compare/v0.27.0...v0.28.0
[0.27.0]: https://github.com/yasyf/cc-interact/compare/v0.26.0...v0.27.0
[0.26.0]: https://github.com/yasyf/cc-interact/compare/v0.25.0...v0.26.0
[0.25.0]: https://github.com/yasyf/cc-interact/compare/v0.24.0...v0.25.0
[0.24.0]: https://github.com/yasyf/cc-interact/compare/v0.23.0...v0.24.0
[0.19.0]: https://github.com/yasyf/cc-interact/compare/v0.18.1...v0.19.0
[0.18.1]: https://github.com/yasyf/cc-interact/compare/v0.18.0...v0.18.1
[0.18.0]: https://github.com/yasyf/cc-interact/compare/v0.17.0...v0.18.0
[0.17.0]: https://github.com/yasyf/cc-interact/compare/v0.16.1...v0.17.0
[0.16.1]: https://github.com/yasyf/cc-interact/compare/v0.16.0...v0.16.1
[0.16.0]: https://github.com/yasyf/cc-interact/compare/v0.15.0...v0.16.0
[0.15.0]: https://github.com/yasyf/cc-interact/compare/v0.14.0...v0.15.0
[0.14.0]: https://github.com/yasyf/cc-interact/compare/v0.13.0...v0.14.0
[0.13.0]: https://github.com/yasyf/cc-interact/compare/v0.12.0...v0.13.0
[0.12.0]: https://github.com/yasyf/cc-interact/compare/v0.11.0...v0.12.0
[0.11.0]: https://github.com/yasyf/cc-interact/compare/v0.10.0...v0.11.0
[0.10.0]: https://github.com/yasyf/cc-interact/compare/v0.9.0...v0.10.0
[0.9.0]: https://github.com/yasyf/cc-interact/compare/v0.8.0...v0.9.0
[0.8.0]: https://github.com/yasyf/cc-interact/compare/v0.7.1...v0.8.0
[0.7.1]: https://github.com/yasyf/cc-interact/compare/v0.7.0...v0.7.1
[0.7.0]: https://github.com/yasyf/cc-interact/compare/v0.6.0...v0.7.0
[0.6.0]: https://github.com/yasyf/cc-interact/compare/v0.5.0...v0.6.0
[0.5.0]: https://github.com/yasyf/cc-interact/compare/v0.1.9...v0.5.0
[0.1.9]: https://github.com/yasyf/cc-interact/compare/v0.1.8...v0.1.9
[0.1.8]: https://github.com/yasyf/cc-interact/compare/v0.1.7...v0.1.8
[0.1.7]: https://github.com/yasyf/cc-interact/compare/v0.1.6...v0.1.7
[0.1.6]: https://github.com/yasyf/cc-interact/compare/v0.1.5...v0.1.6
[0.1.5]: https://github.com/yasyf/cc-interact/compare/v0.1.4...v0.1.5
[0.1.4]: https://github.com/yasyf/cc-interact/compare/v0.1.3...v0.1.4
[0.1.0]: https://github.com/yasyf/cc-interact/releases/tag/v0.1.0
