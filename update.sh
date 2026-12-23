#!/usr/bin/env bash
# Move main to origin/main, rebuild, pre-download the current snapshot pair into SNAPDIR,
# then restart Firedancer and follow the log.  Everything but the restart
# runs while the validator is up, and any failure aborts before it.
# Snapshots come from the first server in CONFIG's [snapshots.sources] that
# answers, or from PEER=http://host:port if set.
# Set PULL=0, BUILD=0 or SNAPSHOT=0 to skip a step.
set -euo pipefail

CONFIG=${CONFIG:-/home/sol/config.toml}
PEER=${PEER:-}
SNAPDIR=${SNAPDIR:-/mnt/ledger/snapshots}
LOG=${LOG:-/home/sol/logs/firedancer.log}
RESTART_CMD=${RESTART_CMD:-sudo systemctl restart firedancer}

die() { echo "error: $*" >&2; exit 1; }

# server URLs in CONFIG's [snapshots.sources]
servers() {
  sed -n '/^[[:space:]]*\[snapshots\.sources\]/,/^[[:space:]]*\[/{s/#.*//;p;}' "$CONFIG" |
    grep -oE "https?://[^\"' ,]+"
}

# filename PEER currently serves at $1 (snapshot.tar.bz2 or incremental-snapshot.tar.bz2)
current() {
  local loc
  loc=$(curl -sI --max-time 10 "$PEER/$1" | awk 'tolower($1)=="location:"{print $2}' | tr -d '\r')
  [[ -n $loc ]] && basename "$loc"
}

# download $1 into SNAPDIR unless it is already there
fetch() {
  [[ -e $SNAPDIR/$1 ]] && return
  echo "downloading $1"
  curl -L --fail -o "$SNAPDIR/.$1.part" "$PEER/$1"
  mv "$SNAPDIR/.$1.part" "$SNAPDIR/$1"
}

main() {
  local repo
  repo=$(dirname "$0")
  if [[ ${PULL:-1} == 1 ]]; then
    git -C "$repo" diff --quiet HEAD || { echo "local changes in $repo, commit or stash them" >&2; exit 1; }
    git -C "$repo" fetch origin
    git -C "$repo" checkout -B main origin/main # releases rewrite main, a pull cannot fast-forward
  fi
  if [[ ${BUILD:-1} == 1 ]]; then nice -n 19 make -C "$repo" -j firedancer; fi

  if [[ ${SNAPSHOT:-1} == 1 ]]; then
    rm -f "$SNAPDIR"/.*.part
    peers=${PEER:-$(servers)} || die "no servers under [snapshots.sources] in $CONFIG, set PEER=http://host:port"
    full=
    for PEER in $peers; do
      full=$(current snapshot.tar.bz2) && break
      echo "no snapshot from $PEER" >&2
    done
    [[ -n $full ]] || die "no snapshot server answered, not restarting: add one under [snapshots.sources] in $CONFIG"
    echo "snapshots from $PEER"
    fetch "$full"
    incr=$(current incremental-snapshot.tar.bz2) || die "no incremental snapshot from $PEER"
    [[ $incr == incremental-snapshot-$(cut -d- -f2 <<<"$full")-* ]] || die "$PEER rotated its full snapshot, rerun"
    fetch "$incr"
    [[ $(current snapshot.tar.bz2) == "$full" ]] || die "$PEER rotated its full snapshot, rerun"
  fi

  echo "restarting: $RESTART_CMD"
  $RESTART_CMD
  exec tail -n 50 -F "$LOG"
}

main "$@"