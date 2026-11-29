module ShardSQLite {
  type Entry = Tx(int) | Reset(int)
  type Mode = Leader | Follower
  type Snapshot = { idx: int, gen: int, base: int, wal: List[int] }

  pure val NODES: Set[int] = Set(1, 2, 3)
  pure val MAX_LOG: int = 3
  pure val MAX_PENDING: int = 1
  pure val TX_VALS: Set[int] = Set(1)
  pure val QUORUMS: Set[Set[int]] = Set(Set(1, 2), Set(1, 3), Set(2, 3))
  pure val EMPTY_ENTRIES: List[Entry] = []
  pure val EMPTY_NATS: List[int] = []
  pure val NO_SNAPSHOT: Snapshot = { idx: 0, gen: 0, base: 0, wal: EMPTY_NATS }

  var log: List[Entry]
  var commit_idx: int -> int
  var applied: int -> int
  var store: int -> int
  var gen: int -> int
  var base: int -> int
  var wal: int -> List[int]
  var shm: int -> int
  var pending: int -> List[Entry]
  var mode: int -> Mode
  var snapshot: Snapshot

  pure def max(a: int, b: int): int = if (a >= b) a else b
  pure def min(a: int, b: int): int = if (a <= b) a else b
  pure def is_leader(m: Mode): bool = match m { | Leader => true | Follower => false }
  pure def is_tx(e: Entry): bool = match e { | Tx(_) => true | Reset(_) => false }
  pure def is_reset(e: Entry): bool = match e { | Reset(_) => true | Tx(_) => false }
  pure def entry_val(e: Entry): int = match e { | Tx(v) => v | Reset(v) => v }
  pure def reset_add(e: Entry): int = if (is_reset(e)) 1 else 0

  pure def reset_count(s: List[Entry], to_idx: int): int =
    s.slice(0, to_idx).foldl(0, (acc, e) => acc + reset_add(e))

  pure def last_reset(s: List[Entry], to_idx: int): int =
    range(0, to_idx).foldl(0, (acc, i) => if (is_reset(s[i])) i + 1 else acc)

  pure def tx_since(s: List[Entry], from_idx: int, to_idx: int): List[int] =
    range(max(0, from_idx - 1), to_idx).foldl(EMPTY_NATS, (acc, i) =>
      if (is_tx(s[i])) acc.append(entry_val(s[i])) else acc)

  def proposed_len(n: int): int = log.length() + pending.get(n).length()

  def proposal_resets(n: int): int =
    reset_count(log.concat(pending.get(n)), log.length() + pending.get(n).length())

  def quorum_covers(idx: int): bool =
    QUORUMS.exists(q => q.forall(n => store.get(n) >= idx))

  def entry_type_ok(s: List[Entry]): bool =
    s.indices().forall(i => and(entry_val(s[i]) >= 0, entry_val(s[i]) <= MAX_LOG))

  def nat_list_ok(s: List[int]): bool =
    s.indices().forall(i => and(s[i] >= 0, s[i] <= MAX_LOG))

  def snapshot_type_ok: bool =
    and(snapshot.idx >= 0, snapshot.idx <= MAX_LOG,
      snapshot.gen >= 0, snapshot.gen <= MAX_LOG,
      snapshot.base >= 0, snapshot.base <= MAX_LOG,
      nat_list_ok(snapshot.wal))

  action init = all {
    log' = EMPTY_ENTRIES,
    commit_idx' = NODES.mapBy(_ => 0),
    applied' = NODES.mapBy(_ => 0),
    store' = NODES.mapBy(_ => 0),
    gen' = NODES.mapBy(_ => 0),
    base' = NODES.mapBy(_ => 0),
    wal' = NODES.mapBy(_ => EMPTY_NATS),
    shm' = NODES.mapBy(_ => 0),
    pending' = NODES.mapBy(_ => EMPTY_ENTRIES),
    mode' = NODES.mapBy(n => if (n == 1) Leader else Follower),
    snapshot' = NO_SNAPSHOT,
  }

  action change_leader = {
    nondet n = NODES.oneOf()
    all {
      not(is_leader(mode.get(n))),
      log' = log,
      commit_idx' = commit_idx,
      applied' = applied,
      store' = store,
      gen' = gen,
      base' = base,
      wal' = wal,
      shm' = shm,
      pending' = NODES.mapBy(_ => EMPTY_ENTRIES),
      mode' = NODES.mapBy(q => if (q == n) Leader else Follower),
      snapshot' = snapshot,
    }
  }
  action buffer_tx = {
    nondet n = NODES.oneOf()
    nondet v = TX_VALS.oneOf()
    all {
      is_leader(mode.get(n)),
      proposed_len(n) < MAX_LOG,
      pending.get(n).length() < MAX_PENDING,
      log' = log,
      commit_idx' = commit_idx,
      applied' = applied,
      store' = store,
      gen' = gen,
      base' = base,
      wal' = wal,
      shm' = shm,
      pending' = pending.setBy(n, old => old.append(Tx(v))),
      mode' = mode,
      snapshot' = snapshot,
    }
  }
  action append_reset = {
    nondet n = NODES.oneOf()
    all {
      is_leader(mode.get(n)),
      applied.get(n) == commit_idx.get(n),
      proposal_resets(n) < MAX_LOG,
      proposed_len(n) < MAX_LOG,
      pending.get(n).length() < MAX_PENDING,
      log' = log,
      commit_idx' = commit_idx,
      applied' = applied,
      store' = store,
      gen' = gen,
      base' = base,
      wal' = wal,
      shm' = shm,
      pending' = pending.setBy(n, old => old.append(Reset(proposal_resets(n) + 1))),
      mode' = mode,
      snapshot' = snapshot,
    }
  }
  action replicate = {
    nondet n = NODES.oneOf()
    nondet peer = NODES.oneOf()
    nondet len = 1.to(MAX_LOG).oneOf()
    all {
      is_leader(mode.get(n)),
      peer != n,
      len <= proposed_len(n),
      len > store.get(peer),
      log' = log,
      commit_idx' = commit_idx,
      applied' = applied,
      store' = store.setBy(peer, _ => len),
      gen' = gen,
      base' = base,
      wal' = wal,
      shm' = shm,
      pending' = pending,
      mode' = mode,
      snapshot' = snapshot,
    }
  }
  action commit_pending = {
    nondet n = NODES.oneOf()
    all {
      is_leader(mode.get(n)),
      pending.get(n).length() > 0,
      store.get(n) >= proposed_len(n),
      quorum_covers(proposed_len(n)),
      log' = log.concat(pending.get(n)),
      commit_idx' = commit_idx.setBy(n, _ => log.concat(pending.get(n)).length()),
      applied' = applied,
      store' = store,
      gen' = gen,
      base' = base,
      wal' = wal,
      shm' = shm,
      pending' = pending.setBy(n, _ => EMPTY_ENTRIES),
      mode' = mode,
      snapshot' = snapshot,
    }
  }
  action notify_commit = {
    nondet n = NODES.oneOf()
    nondet peer = NODES.oneOf()
    all {
      is_leader(mode.get(n)),
      store.get(peer) >= commit_idx.get(n),
      commit_idx.get(peer) < commit_idx.get(n),
      log' = log,
      commit_idx' = commit_idx.setBy(peer, _ => max(commit_idx.get(peer), commit_idx.get(n))),
      applied' = applied,
      store' = store,
      gen' = gen,
      base' = base,
      wal' = wal,
      shm' = shm,
      pending' = pending,
      mode' = mode,
      snapshot' = snapshot,
    }
  }
  action apply_tx = {
    nondet n = NODES.oneOf()
    all {
      applied.get(n) + 1 <= commit_idx.get(n),
      applied.get(n) + 1 <= log.length(),
      is_tx(log[applied.get(n)]),
      log' = log,
      commit_idx' = commit_idx,
      applied' = applied.setBy(n, _ => applied.get(n) + 1),
      store' = store,
      gen' = gen,
      base' = base,
      wal' = wal.setBy(n, old => old.append(entry_val(log[applied.get(n)]))),
      shm' = shm.setBy(n, _ => applied.get(n) + 1),
      pending' = pending,
      mode' = mode,
      snapshot' = snapshot,
    }
  }
  action apply_reset = {
    nondet n = NODES.oneOf()
    all {
      applied.get(n) + 1 <= commit_idx.get(n),
      applied.get(n) + 1 <= log.length(),
      is_reset(log[applied.get(n)]),
      log' = log,
      commit_idx' = commit_idx,
      applied' = applied.setBy(n, _ => applied.get(n) + 1),
      store' = store,
      gen' = gen.setBy(n, _ => entry_val(log[applied.get(n)])),
      base' = base.setBy(n, _ => applied.get(n) + 1),
      wal' = wal.setBy(n, _ => EMPTY_NATS),
      shm' = shm.setBy(n, _ => applied.get(n) + 1),
      pending' = pending,
      mode' = mode,
      snapshot' = snapshot,
    }
  }
  action take_snapshot = {
    nondet n = NODES.oneOf()
    all {
      applied.get(n) > 0,
      log' = log,
      commit_idx' = commit_idx,
      applied' = applied,
      store' = store,
      gen' = gen,
      base' = base,
      wal' = wal,
      shm' = shm,
      pending' = pending,
      mode' = mode,
      snapshot' = {
        idx: applied.get(n),
        gen: gen.get(n),
        base: base.get(n),
        wal: wal.get(n),
      },
    }
  }
  action restore_from_snapshot = {
    nondet n = NODES.oneOf()
    all {
      snapshot.idx > 0,
      snapshot.idx <= commit_idx.get(n),
      log' = log,
      commit_idx' = commit_idx,
      applied' = applied.setBy(n, _ => snapshot.idx),
      store' = store,
      gen' = gen.setBy(n, _ => snapshot.gen),
      base' = base.setBy(n, _ => snapshot.base),
      wal' = wal.setBy(n, _ => snapshot.wal),
      shm' = shm.setBy(n, _ => snapshot.idx),
      pending' = pending,
      mode' = mode,
      snapshot' = snapshot,
    }
  }
  action stale_read = {
    all {
      log' = log,
      commit_idx' = commit_idx,
      applied' = applied,
      store' = store,
      gen' = gen,
      base' = base,
      wal' = wal,
      shm' = shm,
      pending' = pending,
      mode' = mode,
      snapshot' = snapshot,
    }
  }
  action step = any {
    change_leader,
    buffer_tx,
    append_reset,
    replicate,
    commit_pending,
    notify_commit,
    apply_tx,
    apply_reset,
    take_snapshot,
    restore_from_snapshot,
    stale_read,
  }

  val type_ok = {
    and(entry_type_ok(log),
      NODES.forall(n => pending.get(n).length() <= MAX_PENDING),
      NODES.forall(n =>
        and(commit_idx.get(n) >= 0, commit_idx.get(n) <= MAX_LOG,
          applied.get(n) >= 0, applied.get(n) <= MAX_LOG,
          store.get(n) >= 0, store.get(n) <= MAX_LOG,
          gen.get(n) >= 0, gen.get(n) <= MAX_LOG,
          base.get(n) >= 0, base.get(n) <= MAX_LOG,
          shm.get(n) >= 0, shm.get(n) <= MAX_LOG,
          nat_list_ok(wal.get(n)))),
      snapshot_type_ok)
  }

  val applied_never_exceeds_commit = NODES.forall(n =>
    and(applied.get(n) <= commit_idx.get(n), commit_idx.get(n) <= log.length()))

  val store_covers_commit = NODES.forall(n => store.get(n) >= commit_idx.get(n))

  val shm_matches_applied = NODES.forall(n => shm.get(n) == applied.get(n))

  val pending_only_leader = NODES.forall(n =>
    not(is_leader(mode.get(n))) implies pending.get(n).length() == 0)

  val at_most_one_leader =
    NODES.filter(n => is_leader(mode.get(n))).size() <= 1

  val committed_has_quorum = NODES.forall(n =>
    or(commit_idx.get(n) == 0, QUORUMS.exists(q =>
      q.forall(peer => store.get(peer) >= commit_idx.get(n)))))

  val generation_matches_log = NODES.forall(n =>
    gen.get(n) == reset_count(log, applied.get(n)))

  val base_matches_log = NODES.forall(n =>
    base.get(n) == last_reset(log, applied.get(n)))

  val wal_matches_log = NODES.forall(n =>
    wal.get(n) == tx_since(log, base.get(n) + 1, applied.get(n)))

  val snapshot_safe = {
    and(snapshot.idx <= log.length(),
      snapshot.base <= snapshot.idx,
      snapshot.gen == reset_count(log, snapshot.idx),
      snapshot.wal == tx_since(log, snapshot.base + 1, snapshot.idx))
  }
}
