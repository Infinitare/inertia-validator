# Keeping this Firedancer-only fork in sync with upstream

This fork is built on `firedancer-io/firedancer` mainnet tags.  It
started as a fork of `harmonic/samba` and still carries Harmonic's
block engine and relayer client, taken from `v26.10.8-harmonic` and
maintained here since; Harmonic's later releases are not merged (see
[Harmonic's code](#harmonics-code-in-this-fork)).

Upstream built both Frankendancer and Firedancer from one tree until
v26.11, when firedancer-io removed Frankendancer, the `agave` submodule
and every `is_firedancer`/`is_agave` switch.  This fork carried only
Firedancer before that, and this directory holds the tooling that took
Frankendancer out.  Since v26.11 the strip has almost nothing left to
do; it stays as a guard against anything coming back.

The design goal is that your own changes survive upstream merges.  Two
things make that work:

1. **Deletions, not rewrites.**  Frankendancer is removed by deleting
   whole paths.  Git merges deletions cleanly; it only stops to ask when
   upstream modified a file you deleted, and then the answer is always
   "stay deleted".  Rewriting shared files instead would conflict on
   every upstream touch.
2. **A short, reviewed edit list.**  A bounded set of shared files was
   edited (see below).  Those are the only places an upstream merge can
   raise a real content conflict caused by this fork.

## Moving to a new mainnet release

`main` is a firedancer-io mainnet tag plus **one** commit, "inertia:
harmonic patch + frankendancer strip + grpc streaming tile", which holds
everything this fork adds: the Harmonic client code we kept, the strip
and our own features.  Check which tags are mainnet-ready on
https://github.com/firedancer-io/firedancer/releases, then replay our
tree as a three-way merge onto the new tag, using the old tag as the
base:

```console
$ git fetch firedancer --tags
$ S=$(git commit-tree main^{tree} -p 'vOLD^{commit}' -m delta)
$ git checkout -b inertia/vNEW 'vNEW^{commit}'
$ git cherry-pick --no-commit $S
$ contrib/harmonic/strip-frankendancer.sh
```

Conflicts are then only where upstream touched something we changed.
Commit the result as the single inertia commit on `vNEW`.  Where
upstream replaced code our strip had edited (Frankendancer removal in
`run.c`, `test_topob.c`, config parsing), take upstream's file whole:
the auto-merged hunks interleave our de-indentation with upstream's
braces.  v26.11.1 was rebuilt this way from v26.10.8.

Then look at Harmonic's tag for the same release, without merging it.
Their block engine and relayer protocol is the one thing that can break
us from outside:

```console
$ git fetch upstream --tags
$ git diff vOLD-harmonic vNEW-harmonic -- src/disco/bundle/proto
$ git log --oneline vNEW..vNEW-harmonic
```

If the `.proto` files changed, port the change to our client by hand
(nanopb 0.4.9.1; `make -C src/disco/bundle/proto`).  Harmonic's other
changes are optional: take a fix only for code we run, and leave block
mode and refactors out.

Then recompute the `sizeof(fd_config_t)` assert in
`src/app/shared/fd_config_json.c`: the grpc and bundle config change
the struct layout.  Without a Linux box, the front end alone
gives it: `-fsyntax-only` a TU that includes `app/shared/fd_config.h`
and initializes `char (*p)[ sizeof(fd_config_t) ] = 1;`, with `-target
x86_64-apple-macos13`, `-DFD_HAS_HOSTED=1 -DFD_HAS_X86=1 -DFD_HAS_INT128=1`
and `PATH_MAX` forced to 4096; the error names the size.  Check it
reproduces the old assert on the old tree first.  A plain
`-fsyntax-only` of `fd_config_json.c` on macOS always trips the assert,
since `PATH_MAX` is 1024 there.

Then regenerate metrics (`make -C src/disco/metrics metrics`); since v26.10
that also lints names and fails on any unreferenced metric.

## Checking the tree by hand

```console
$ contrib/harmonic/strip-frankendancer.sh --check   # report only
$ contrib/harmonic/strip-frankendancer.sh           # strip
```

Both are idempotent and exit 0 when the tree is clean.  Worth wiring into
CI or a pre-commit hook if you want the guarantee enforced.

## What gets removed

`frankendancer-paths.txt` is the source of truth — it is read by both
scripts.  When an upstream merge brings in a new Frankendancer-only
directory, add it there rather than deleting it by hand; that keeps the
next merge automatic.

Since v26.11 upstream ships none of `agave`, `.gitmodules`,
`src/app/fdctl`, `src/app/fddev`, `src/discoh`, the submodule actions,
the release-tagging scripts or the gossip differential fuzzer patch, so
those entries only guard against a revert.  Upstream still carries:

| Path | Why |
|---|---|
| `src/disco/README.md` | Historical Frankendancer filtering diagram, ending at the Agave validator |
| `contrib/tool/extract_abi.py` | Extracts Agave's `RuntimeTransaction` layout for `fd_bank_abi.c` |

`book/api/cli.md` was on the list until v26.11, when upstream replaced
the `fdctl` reference with the `firedancer` one under that name; it is
no longer removed.

### Agave is not always Frankendancer

Worth knowing before you add to that list.  Agave appears in this tree in
two unrelated roles:

* **Linked into Frankendancer** as a Rust static library — that is the
  `agave` submodule, and it is gone.
* **As an external peer** for localnet testing, cloned separately and run
  as a neighbouring validator.  Firedancer supports and is tested this
  way, so `contrib/agave-cluster` and `contrib/test/setup_fd_cluster*.sh`
  stay.  (Upstream dropped the `test_firedancer_localnet.yml` workflow
  that drove them in v26.)

`contrib/bundle-test-server` and `contrib/ledger-gen` are Rust but are
not Frankendancer either — they are dev tools for the bundle client and
for generating test ledgers, both of which Firedancer uses.

## Shared files edited by this fork

Besides our own files (`src/discof/grpc`, `src/waltz/grpc/fd_grpc_server*`,
`contrib/harmonic`, `contrib/test/grpc_smoke.py`, the bundle changes
below), these upstream files carry edits:

| File | Change |
|---|---|
| `.github/workflows/*.yml` | Deleted `cbmc`, `coverage_test_vectors` and the `on_*` dispatchers, which only run on firedancer-io's self-hosted runners; `check_seccomp.yml` gets `contents: read` |
| `.github/workflows/harmonic-draft-release.yml` | Not in harmonic's v26 branches; carried by this fork.  Releases from `src/app/firedancer/version.mk` |
| `.github/workflows/inertia-build.yml` | Fork-only compile and unit-test workflow for GitHub-hosted runners |
| `.github/dependabot.yml` | Deleted; dependency bumps come from upstream merges.  If a merge conflicts on it, keep it deleted |
| `config/everything.mk` | Dropped the stale `rust` phony goal and the Rust note in `make help` |
| `contrib/test/ci_tests.sh` | Default `TARGETS` builds `firedancer` |
| `src/app/shared/test_config_parse.c` | The oversized-array case uses a Firedancer key; upstream's still uses removed Frankendancer keys and passes only because they are unknown |
| `src/app/firedancer/main.c`, `src/app/firedancer-dev/main.h` | Register `fd_tile_grpc` |
| `src/app/firedancer/topology.c`, `src/disco/topo/fd_topo.h`, `src/app/shared/fd_config*` | The grpc tile and `[tiles.grpc]`; the `relayer_lease` fseq between bundle and verify; the relayer URL and `strategy` in `[tiles.bundle]` |
| `src/disco/topo/fd_topob_layout.c` | `grpc` row in `TILE_CLASS` and the cold SMT tier, next to `rpc`; without it auto layout leaves the tile floating |
| `src/disco/metrics/generate/types.py` | `GRPC` tile type, after upstream's last id |
| `src/disco/events/fd_event_client.c` | `tx_flush()` encrypts queued HTTP/2 bytes (`fd_grpc_client_tls_tx`) instead of only flushing parked ciphertext |
| `src/disco/verify/fd_verify_tile.c` | Drops transactions from our own QUIC TPU while the relayer lease is live (`RelayerOnly`) |
| `src/disco/tiles.h`, `src/discof/execle/fd_execle_tile.c` | Per-transaction instruction errors and bundle position in the microblock trailer, for the grpc stream |
| `src/discof/replay/fd_replay_tile.c` | Alpenglow leader slots end 20 ms later each (`FD_HARMONIC_AG_SLOT_EXTENSION_NS`) |
| `book/guide/*.md`, `doc/*`, `CLAUDE.md`, `README.md` | Firedancer-only wording; the README's Inertia connection section |

The Frankendancer config union, `is_firedancer`, `is_agave`,
`reserve_agave_cores` and the `agave_affinity` fields, which this fork
used to strip by hand, are gone upstream since v26.11.

## Harmonic's code in this fork

Up to v26.11.0 this fork was rebuilt on each `vX-harmonic` tag.  From
v26.11.1 it is built on the plain firedancer-io tag, with the Harmonic
code taken from `v26.10.8-harmonic` and ported forward by us.  Harmonic
block mode (the engine streaming whole blocks, `SubscribeBlocks2`) was
never switched on here and was removed with that move, from the bundle
tile, pack, execle, metrics and tests.  Pack and execle are now
upstream plus our `commit_first_only` change.

What is left of Harmonic's patch:

* The relayer (TPU) connection in the bundle tile, `relayer.proto`,
  `FD_TXN_M_TPU_SOURCE_HTPU`, and gossip advertising the relayer's TPU
  (`fd_bundle_tpu.h`, `fd_gossip_set_contact_info`).
* `SetStrategy`, `[tiles.bundle] strategy` and the `set-strategy`
  command.
* `SubmitLeaderWindowInfo` on becoming leader.
* Access token refresh in `fd_bundle_auth.c`.
* The crank handling a block builder equal to our identity
  (`fd_bundle_crank.c`).
* `block.proto` and `SubscribeBlocks2` in `block_engine.proto`, kept so
  the protos match Harmonic's; nothing uses them.

Harmonic changes from `v26.11.1-harmonic` left out on purpose: the
separate relayer queue, the leader-slot fallback when the block stream
is down, block cost admission in execle, the block builder default and
the related tests and metrics.  Three fixes for code we do run were
also left out and can be ported if they matter:

* A 3 s connect timeout on the relayer connection, as upstream added for
  the block engine in `0851a253c8`.  Without it a stalled connect waits
  out the kernel's SYN retries (~2 min).
* `fd_grpc_client_set_https()` on the relayer connection, so a plain
  `http://` relayer URL sends `:scheme http`.
* Gossip updates for the relayer only on connected/disconnected and
  address changes, not every state change, since gossip leaves that link
  unconsumed until it knows the shred version.

### Bundle client

* `tpu.proto` is `relayer.proto` (package `relayer`), and the
  `tpu_*` nanopb types are `relayer_*` in `fd_bundle_client.c`.
* `strategy` accepts only `fba`, in `fd_config.c` and `set_strategy.c`.
* `BundleUuid.commit_first_only` (field 1000) travels in `fd_txn_m_t`
  and the bundle tile's pending txn to pack, which sets
  `FD_TXN_P_FLAGS_COMMIT_FIRST_ONLY`; execle runs the whole bundle,
  then re-runs and commits only its first transaction.
* Gossip advertises `FD_GOSSIP_CONTACT_INFO_CLIENT_FIREDANCER`, not
  harmonic's client id.
* Two pending queues: `pending_bundles` (ours) drains before
  `pending_txns` (block engine and relayer packets).  The engine client
  steps whenever no bundle is queued; the relayer client only while
  `pending_txns` is below half full.  While bundles are held, a queued
  leader window info still goes out
  (`fd_bundle_client_step_leader_window`).

### Tower votes across skipped slots

Up to v26.10 this fork patched `push_vote()` in
`src/choreo/tower/fd_tower.c` to keep votes across up to 7 skipped
slots.  Upstream removed Tower BFT in v26.11 (Alpenglow is the only
consensus), so the patch is gone with it.
