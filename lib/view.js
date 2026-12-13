const { Readable, getStreamError } = require('streamx')
const CloseErrorStream = require('./close-error-stream.js')
const b4a = require('b4a')

const hintsCodec = require('./hints.js')
const { deriveTail } = require('./tail.js')
const { core } = require('./keys.js')
const schema = require('../encoding/spec/hyperschema')

const CORE_HEAD = schema.getEncoding('@core/head')
const NULL_READ = { get: () => Promise.resolve(null) }
const ORDER = Symbol('tail-order')
const STAMP = Symbol('lifecycle-stamp')

class OverlayStream extends Readable {
  constructor(stream, start, end, reverse, changes, cleared) {
    super()

    this.start = start
    this.end = end
    this.reverse = reverse
    this.changes = changes
    this.cleared = cleared
    this.change = 0
    this.range = 0

    this._stream = stream
    this._drained = false

    this._stream.on('readable', this._drainMaybe.bind(this))
    this._stream.on('error', noop)
    this._stream.on('close', this._onclose.bind(this))
  }

  _drainMaybe() {
    if (this._drained === true) return
    this._drained = this._onreadable()
  }

  _onclose() {
    if (this.destroying) return

    const err = getStreamError(this._stream)

    if (err !== null) {
      this.destroy(err)
      return
    }

    while (this.change < this.changes.length) {
      const c = this.changes[this.change++]
      const key = c[0]
      const value = c[1]

      if (value !== null && this._inRange(key)) this.push({ key, value })
    }

    this.push(null)
    this._stream = null
  }

  _onreadable() {
    let data = this._stream.read()
    if (data === null) return false

    let drained = false

    do {
      if (this._push(data) === true) drained = true
      data = this._stream.read()
    } while (data !== null)

    return drained
  }

  _read(cb) {
    this._drained = this._onreadable()
    cb(null)
  }

  _predestroy() {
    this._stream.destroy()
  }

  _push(entry) {
    const key = entry.key

    while (this.range < this.cleared.length) {
      const c = this.cleared[this.range]

      // we moved past the range
      if (this.reverse ? b4a.compare(key, c[0]) < 0 : b4a.compare(c[2], key) <= 0) {
        this.range++
        continue
      }

      // we didnt move past and are in, drop
      if (b4a.compare(c[0], key) <= 0 && b4a.compare(key, c[2]) < 0) {
        return false
      }

      break
    }

    let updated = false

    while (this.change < this.changes.length) {
      const c = this.changes[this.change]
      const key = c[0]
      const value = typeof c[1] === 'string' ? b4a.from(c[1]) : c[1]
      const cmp = b4a.compare(key, entry.key)

      // same value, if not deleted, return new one
      if (cmp === 0) {
        this.change++
        if (value === null || this._inRange(key) === false) return updated
        this.push({ key, value })
        return true
      }

      // we moved past the change, push it
      if (this.reverse ? cmp > 0 : cmp < 0) {
        this.change++
        if (value === null || this._inRange(key) === false) continue
        this.push({ key, value })
        updated = true
        continue
      }

      this.push(entry)
      return true
    }

    this.push(entry)
    return true
  }

  _inRange(key) {
    return b4a.compare(this.start, key) <= 0 && b4a.compare(key, this.end) < 0
  }
}

class Overlay {
  constructor() {
    this.indexed = 0
    this.changes = null
    this.cleared = null
    this.reverse = false
  }

  update(view, reverse) {
    if (view.indexed === this.indexed) return

    const changes = view.map === null ? [] : [...view.map.values()]
    const cleared = view.cleared === null ? [] : view.cleared.slice(0)

    const cmp = reverse ? cmpChangeReverse : cmpChange

    changes.sort(cmp)
    cleared.sort(cmp)

    this.indexed = view.indexed
    this.changes = changes
    this.cleared = cleared
    this.reverse = reverse
  }

  createStream(stream, start, end, reverse) {
    return new OverlayStream(
      stream,
      start,
      end,
      reverse,
      this.reverse === reverse ? this.changes : reverseArray(this.changes),
      this.reverse === reverse ? this.cleared : reverseArray(this.cleared)
    )
  }
}

class View {
  constructor() {
    this.map = null
    this.indexed = 0
    this.changes = null
    this.cleared = null
    this.overlay = null
    this.snap = null
    this.readers = 0
    this.owners = null
  }

  snapshot() {
    if (this._attached()) return this.snap.snapshot()

    const snap = new View()

    snap.map = this.map
    snap.indexed = this.indexed
    snap.changes = this.changes
    snap.cleared = this.cleared
    // reservation planning consumes owners synchronously, snapshots never do
    snap.owners = this.owners

    if (this._frozen()) return snap

    this.readers++
    snap.snap = this

    return snap
  }

  readStart() {
    if (this.snap !== null) this.readers++
  }

  readStop() {
    if (this.snap !== null && --this.readers === 0) this.snap.readers--
  }

  size() {
    return this.changes === null ? 0 : this.changes.length
  }

  updated() {
    return this.changes === null
  }

  get(read, key) {
    return this.changes === null ? read.get(key) : this._indexAndGet(read, key)
  }

  reset() {
    this.indexed = 0
    this.snap = this.map = this.changes = this.cleared = this.overlay = null
    this.owners = null
  }

  iterator(db, start, end, reverse) {
    if (dbClosing(db)) return new CloseErrorStream(new Error('RocksDB session is closed'))

    const stream = db.iterator({ gte: start, lt: end, reverse })
    if (this.changes === null) return stream

    this._index()

    if (this.overlay === null) this.overlay = new Overlay()
    this.overlay.update(this, reverse)
    return this.overlay.createStream(stream, start, end, reverse)
  }

  _indexAndGet(read, key) {
    this._index()
    const change = this.map.get(b4a.toString(key, 'hex'))

    if (change === undefined) {
      return this.cleared === null ? read.get(key) : this._readAndMaybeDrop(read, key)
    }

    return Promise.resolve(change[1])
  }

  async _readAndMaybeDrop(read, key) {
    const cleared = this.cleared // in case its cleared
    const value = await read.get(key)
    if (value === null) return null

    for (let i = 0; i < cleared.length; i++) {
      const c = cleared[i]
      // check if in range
      if (b4a.compare(c[0], key) <= 0 && b4a.compare(key, c[2]) < 0) return null
    }

    return value
  }

  _attached() {
    return this.snap !== null && this.changes === this.snap.changes
  }

  _frozen() {
    return this.changes === null || (this.snap !== null && this.changes !== this.snap.changes)
  }

  _index() {
    // if we are a snap and we are still attached (ie no mutations), simply copy the refs
    if (this._attached()) {
      this.snap._index()
      this.map = this.snap.map
      this.cleared = this.snap.cleared
      this.indexed = this.snap.indexed
      return
    }

    if (this.map === null) this.map = new Map()
    if (this.changes.length === this.indexed) return

    while (this.indexed < this.changes.length) {
      const c = this.changes[this.indexed++]

      if (c[2] === null) this.map.set(b4a.toString(c[0], 'hex'), c)
      else this._indexRange(c)
    }
  }

  _indexRange(range) {
    const s = b4a.toString(range[0], 'hex')
    const e = b4a.toString(range[2], 'hex')

    for (const [key, c] of this.map) {
      if (s <= key && key < e) this.map.set(key, [c[0], null, null])
    }

    if (this.cleared === null) this.cleared = []
    this.cleared.push(range)
  }

  apply(changes, owners) {
    if (this.snap !== null) throw new Error('Illegal to push changes to a snapshot')

    if (this.readers !== 0 && this.changes !== null) {
      this.changes = this.changes.slice(0)
      this.cleared = this.cleared === null ? null : this.cleared.slice(0)
      this.map = this.map === null ? null : new Map([...this.map])
    }

    if (owners !== null && owners !== undefined) {
      if (this.owners === null) this.owners = new Set()
      for (const key of owners) this.owners.add(key)
    }

    if (this.changes === null) {
      this.changes = changes
      return
    }

    for (let i = 0; i < changes.length; i++) {
      this.changes.push(changes[i])
    }
  }

  static flush(changes, db, owners) {
    if (changes === null) return Promise.resolve(true)
    return flushChanges(changes, db, owners)
  }

  // private: hold a default core's reservation (waits for prior work, blocks later work)
  static withLock(db, pointer, fn) {
    return locked(db, ['d' + pointer], false, fn)
  }

  // private: lifecycle barrier for deletes, clear and rebinds
  static exclusive(db, fn) {
    return locked(db, null, true, fn)
  }

  // private: bumps when a lifecycle batch commits, so a lookup can detect pointer reuse
  static stamp(db) {
    const stamp = db._state[STAMP]
    return stamp === undefined ? 0 : stamp
  }
}

module.exports = View

// Synchronous staging: reserve this batch's place before any await so overlapping
// submissions keep the order upstream writes them in. Ordinary operations reach the
// native batch here, while head/hints intents fold into one record per data pointer;
// their final writes are deferred to the end of the same batch.
function flushChanges(changes, db, owners) {
  let write = null
  let plan = null

  try {
    write = db.write({ autoDestroy: true })
    plan = stageChanges(write, changes, owners)
  } catch (err) {
    if (write !== null) write.destroy() // not flushed, so the handle is still ours
    return Promise.reject(err)
  }

  let read = null

  if (plan.needsRead) {
    try {
      read = db.read()
    } catch (err) {
      write.destroy()
      return Promise.reject(err)
    }
  }

  const keys = [...plan.keys]
  const entry = reserve(db, keys, plan.lifecycle)
  let submitted = false
  const ready = entry.waits.length === 0 ? null : Promise.all(entry.waits)

  const run = async () => {
    await resolveTails(plan, read, write)
    submitted = true
    await write.flush()
    if (plan.invalidate) bumpStamp(db)
    return true
  }

  const promise = ready === null ? run() : ready.then(run)

  return promise.finally(() => {
    try {
      if (!submitted) write.destroy()
      if (read !== null) read.destroy()
    } finally {
      release(entry)
    }
  })
}

function locked(db, keys, barrier, fn) {
  const entry = reserve(db, keys, barrier)
  const ready = entry.waits.length === 0 ? null : Promise.all(entry.waits)
  const promise = ready === null ? Promise.resolve().then(fn) : ready.then(fn)

  return promise
    .then((result) => {
      if (barrier) bumpStamp(db)
      return result
    })
    .finally(() => release(entry))
}

function applyChange(write, change) {
  const start = change[0]
  const value = change[1]
  const end = change[2]

  if (end !== null) write.tryDeleteRange(start, end)
  else if (value !== null) write.tryPut(start, value)
  else write.tryDelete(start)
}

// One pass over the submitted list. Every head, hints or page intent for a data
// pointer folds into one record: last non-tail fields, last head write, all page spans,
// and whether a default-tagged intent authorizes a first tail. Page operations are
// staged in submission order; head and hints writes are emitted once when resolving the
// record. Overlay-only (named-session) intents never authorize a first tail, but they
// maintain a committed tail and reserve the data pointer with the rest of the batch.
function stageChanges(write, changes, owners) {
  const records = new Map()
  const keys = new Set()
  const kept = []
  let lifecycle = false
  let invalidate = false
  let cleared = false

  if (owners !== null && owners !== undefined) {
    for (const key of owners) keys.add(key)
  }

  for (let i = 0; i < changes.length; i++) {
    const change = changes[i]
    const meta = change[3]

    if (meta === undefined) {
      applyChange(write, change)
      continue
    }

    if (meta.kind === 'lifecycle') {
      lifecycle = true
      if (meta.invalidate === true) invalidate = true
      // a store clear discards earlier records and their page/base visibility
      if (meta.clear === true) {
        cleared = true
        records.clear()
        kept.length = 0
      }
      applyChange(write, change)
      continue
    }

    const pointer = meta.pointer
    let record = records.get(pointer)

    if (record === undefined) {
      record = {
        pointer,
        head: undefined,
        hints: null,
        seed: false,
        mutated: false,
        hinted: false,
        spans: []
      }
      records.set(pointer, record)
    }

    if (meta.kind === 'head' || meta.kind === 'page') {
      if (meta.overlay !== true) record.mutated = true
    } else if (meta.kind === 'hints') {
      record.hinted = true
    }

    if (meta.kind !== 'seed') keys.add('d' + pointer)

    if (meta.kind === 'head') {
      record.head = change[1]
    } else if (meta.kind === 'hints') {
      record.hints = change[1]
    } else if (meta.kind === 'seed') {
      // intent only: committed head/hints decide whether a genuinely empty pointer is seeded
      record.seed = true
    } else {
      record.spans.push([meta.start, meta.end])
      kept.push(change)
      applyChange(write, change)
    }
  }

  return {
    records,
    keys,
    lifecycle,
    invalidate,
    cleared,
    needsRead: !cleared && records.size > 0,
    overlay: buildOverlay(kept)
  }
}

// One read batch for the committed heads and hints the authoritative records need, then
// derive final pages through the narrow overlay and emit at most one final head/hints
// put per data pointer directly on the unsubmitted native batch.
async function resolveTails(plan, read, write) {
  const records = plan.records
  const adapter = read === null ? NULL_READ : { get: (key) => readValue(read, key) }

  if (plan.needsRead) {
    const pending = []

    try {
      for (const record of records.values()) {
        const edits = record.head !== undefined || record.spans.length > 0

        // observe each request as it is queued: a later synchronous get error must not
        // orphan an earlier promise
        const head = edits || record.seed ? read.get(core.head(record.pointer)) : null
        if (head !== null) pending.push(head)
        const hints = read.get(core.hints(record.pointer))
        pending.push(hints)
        record.read = { head, hints }
      }

      read.tryFlush()
    } catch (err) {
      for (const promise of pending) promise.catch(noop)
      throw err
    }

    const values = await Promise.all(pending)
    let at = 0

    for (const record of records.values()) {
      if (record.read.head !== null) record.read.head = values[at++]
      record.read.hints = values[at++]
    }
  }

  for (const [pointer, record] of records) {
    const committed = record.read
    const rawHints = committed === undefined ? null : committed.hints
    const current = rawHints === null ? null : hintsCodec.decode(rawHints)
    const head = committed === undefined ? null : decodeHead(committed.head)

    // the last head write wins for visibility, in submission order
    if (record.head !== undefined) applyChange(write, [core.head(pointer), record.head, null])

    let tail

    // a numeric committed tail authorizes same-batch maintenance of this physical data
    // even when the change came through a named handle; without one a named-only change
    // must not derive, seed or forge a tail
    const known = current !== null && typeof current.tailContiguousLength === 'number'
    const edits = record.head !== undefined || record.spans.length > 0

    if (record.mutated || (edits && known)) {
      const stagedHead = record.head === undefined ? null : decodeHead(record.head)
      const length =
        record.head !== undefined
          ? stagedHead === null
            ? 0
            : stagedHead.length
          : head === null
            ? 0
            : head.length

      if (length === 0) {
        tail = 0
      } else {
        // committed hints are certified against the committed head and pages by every
        // earlier publication, so only this batch's pages need the overlay
        const previous =
          head !== null && known
            ? { length: head.length, tail: current.tailContiguousLength, touched: record.spans }
            : null

        tail = await deriveTail(
          length,
          (page) => pageValue(adapter, plan.overlay, pointer, page),
          previous
        )
      }
    } else if (edits) {
      // only page spans can stale a paused fill's scan; the raw-head recheck on
      // publication rejects a changed head
      if (record.spans.length > 0) plan.invalidate = true
      if (!record.hinted) continue
      tail = undefined
    } else if (record.seed === true && (plan.cleared || (head === null && rawHints === null))) {
      // a seed only initializes a genuinely empty pointer; a clear discards its predecessors
      tail = 0
    } else if (record.seed === true && !record.hinted && record.hints === null) {
      // live hints (including legacy bytes) or a head already answer for this pointer;
      // with no hints, absence stays for the lazy lookup and is not manufactured here
      continue
    } else if (record.hinted) {
      if (!plan.cleared && known) tail = current.tailContiguousLength
    }

    const buffer = hintsCodec.resolveHints(current, rawHints, record.hints, tail)
    if (buffer !== null) applyChange(write, [core.hints(pointer), buffer, null])
  }
}

// The narrow overlay holds ordered tagged page operations and overlay-only page
// operations from named-session transactions (which can alias a tracked data pointer).
// Untagged block and tree payloads are never indexed; a store clear resets records,
// alias spans and the overlay.
function buildOverlay(kept) {
  if (kept.length === 0) return null

  const overlay = new View()
  overlay.apply(kept)
  return overlay
}

// Serial page misses reuse the submitted read batch, so a queued or closed session
// never falls back to a fresh db.get. Overlay hits never touch (or flush) it.
async function pageValue(adapter, overlay, pointer, page) {
  const key = core.bitfield(pointer, page, 0)
  const value = await (overlay === null ? adapter.get(key) : overlay._indexAndGet(adapter, key))
  return typeof value === 'string' ? b4a.from(value) : value
}

function readValue(read, key) {
  const value = read.get(key)

  try {
    read.tryFlush()
  } catch (err) {
    value.catch(noop)
    throw err
  }

  return value
}

function decodeHead(buffer) {
  if (buffer === null) return null
  return CORE_HEAD.decode({ start: 0, end: buffer.byteLength, buffer })
}

function bumpStamp(db) {
  db._state[STAMP] = View.stamp(db) + 1
}

function getOrder(db) {
  const state = db._state
  let order = state[ORDER]
  if (order === undefined) {
    order = { keys: new Map(), barrier: null }
    state[ORDER] = order
  }
  return order
}

// Reserve this batch's completion in submission order. Overlapping batches wait for
// the reservation they would otherwise overtake; a lifecycle barrier waits for every
// current reservation and blocks later submissions until it is done.
function reserve(db, keys, barrier) {
  const order = getOrder(db)
  const waits = []
  let seen = null

  const wait = (promise) => {
    if (promise === null || promise === undefined) return
    if (seen === null) seen = new Set()
    if (seen.has(promise)) return
    seen.add(promise)
    waits.push(promise)
  }

  if (barrier) {
    for (const promise of order.keys.values()) wait(promise)
    wait(order.barrier)
  } else {
    wait(order.barrier)
  }

  if (keys !== null) {
    for (let i = 0; i < keys.length; i++) wait(order.keys.get(keys[i]))
  }

  const entry = { order, keys, barrier, waits, promise: null, resolve: null }
  entry.promise = new Promise((resolve) => {
    entry.resolve = resolve
  })

  if (keys !== null) {
    for (let i = 0; i < keys.length; i++) order.keys.set(keys[i], entry.promise)
  }
  if (barrier) order.barrier = entry.promise

  return entry
}

function release(entry) {
  entry.resolve()

  const order = entry.order
  if (entry.keys !== null) {
    for (let i = 0; i < entry.keys.length; i++) {
      const key = entry.keys[i]
      if (order.keys.get(key) === entry.promise) order.keys.delete(key)
    }
  }
  if (entry.barrier && order.barrier === entry.promise) order.barrier = null
}

function cmpChange(a, b) {
  const c = b4a.compare(a[0], b[0])
  return c === 0 ? b4a.compare(a[2], b[2]) : c
}

function cmpChangeReverse(a, b) {
  return cmpChange(b, a)
}

function noop() {}

function reverseArray(list) {
  const r = new Array(list.length)
  for (let i = 0; i < list.length; i++) r[r.length - 1 - i] = list[i]
  return r
}

// TODO: expose from rocks instead
function dbClosing(db) {
  return db._state.closing || db._index === -1
}
