const { Readable, getStreamError } = require('streamx')
const CloseErrorStream = require('./close-error-stream.js')
const b4a = require('b4a')
const rrp = require('resolve-reject-promise')

const hintsCodec = require('./hints.js')
const { deriveTail } = require('./tail.js')
const { core } = require('./keys.js')
const schema = require('../encoding/spec/hyperschema')

const CORE_HEAD = schema.getEncoding('@core/head')
const NULL_READ = { get: () => Promise.resolve(null) }
const ORDER = Symbol.for('hypercore-storage/tail-order')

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

  static async flush(changes, db, owners) {
    if (changes === null) return true

    let write = null
    let read = null
    let entry = null
    let submitted = false

    try {
      write = db.write({ autoDestroy: true })
      const plan = stageChanges(write, changes, owners)
      if (plan.needsRead) read = db.read()
      entry = reserve(db, plan.keys, plan.lifecycle)
      if (entry.waits.size > 0) await Promise.all(entry.waits)
      await resolveTails(plan, read, write)
      submitted = true
      await write.flush()
      if (plan.cleared) bumpClearGeneration(db)
      return true
    } finally {
      try {
        if (!submitted && write !== null) write.destroy()
        if (read !== null) read.destroy()
      } finally {
        if (entry !== null) release(entry)
      }
    }
  }

  static exclusive(db, fn) {
    return locked(db, null, true, fn)
  }

  static clearGeneration(db) {
    const order = db._state[ORDER]
    return order === undefined ? 0 : order.clearGeneration
  }
}

module.exports = View

async function locked(db, keys, barrier, fn) {
  const entry = reserve(db, keys, barrier)

  try {
    await (entry.waits.size === 0 ? null : Promise.all(entry.waits))
    const result = await fn()
    return result
  } finally {
    release(entry)
  }
}

function applyChange(write, change) {
  const start = change[0]
  const value = change[1]
  const end = change[2]

  if (end !== null) write.tryDeleteRange(start, end)
  else if (value !== null) write.tryPut(start, value)
  else write.tryDelete(start)
}

function stageChanges(write, changes, owners) {
  const records = new Map()
  const keys = new Set(owners)
  const kept = []
  let lifecycle = false
  let cleared = false

  for (let i = 0; i < changes.length; i++) {
    const change = changes[i]
    const meta = change[3]

    if (meta === undefined) {
      applyChange(write, change)
      continue
    }

    if (meta.kind === 'lifecycle') {
      lifecycle = true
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
      record = { head: undefined, hints: null, seed: false, defaultEdit: false, spans: [] }
      records.set(pointer, record)
    }

    if ((meta.kind === 'head' || meta.kind === 'page') && meta.overlay !== true) {
      record.defaultEdit = true
    }

    if (meta.kind !== 'seed') keys.add('d' + pointer)

    if (meta.kind === 'head') record.head = change[1]
    else if (meta.kind === 'hints') record.hints = change[1]
    else if (meta.kind === 'seed') record.seed = true
    else {
      record.spans.push([meta.start, meta.end])
      const staged =
        meta.kind === 'page' && change[2] === null && change[1] !== null
          ? [change[0], copyPage(change[1]), change[2], meta]
          : change
      kept.push(staged)
      applyChange(write, staged)
    }
  }

  let overlay = null
  if (kept.length > 0) {
    overlay = new View()
    overlay.apply(kept)
  }

  return {
    records,
    keys,
    lifecycle,
    cleared,
    needsRead: !cleared && records.size > 0,
    overlay
  }
}

async function resolveTails(plan, read, write) {
  const records = plan.records
  const adapter = read === null ? NULL_READ : { get: (key) => readValue(read, key) }

  if (plan.needsRead) {
    const pending = []

    try {
      for (const [pointer, record] of records) {
        const edited = record.head !== undefined || record.spans.length > 0
        if (edited || record.seed) {
          record.readHead = read.get(core.head(pointer))
          pending.push(record.readHead)
        }
        record.readHints = read.get(core.hints(pointer))
        pending.push(record.readHints)
      }
      read.tryFlush()
    } catch (err) {
      for (const promise of pending) promise.catch(noop)
      throw err
    }

    await Promise.all(pending)
  }

  for (const [pointer, record] of records) {
    const rawHints = record.readHints === undefined ? null : await record.readHints
    const rawHead = record.readHead === undefined ? null : await record.readHead
    const current = rawHints === null ? null : hintsCodec.decode(rawHints)
    const committedHead = decodeHead(rawHead)

    if (record.head !== undefined) applyChange(write, [core.head(pointer), record.head, null])

    const known = current !== null && typeof current.tailContiguousLength === 'number'
    const edited = record.head !== undefined || record.spans.length > 0
    let tail

    if (record.defaultEdit || (edited && known)) {
      const head = record.head === undefined ? committedHead : decodeHead(record.head)
      const length = head === null ? 0 : head.length

      tail = await deriveTail(
        length,
        (page) => pageValue(adapter, plan.overlay, pointer, page),
        committedHead !== null && known
          ? {
              length: committedHead.length,
              tail: current.tailContiguousLength,
              touched: record.spans
            }
          : null
      )
    } else if (edited) {
      if (record.hints === null) continue
      tail = undefined
    } else if (record.seed && (plan.cleared || (committedHead === null && rawHints === null))) {
      tail = 0
    } else if (record.hints !== null) {
      tail = !plan.cleared && known ? current.tailContiguousLength : undefined
    } else {
      continue
    }

    const buffer = hintsCodec.resolveHints(current, rawHints, record.hints, tail)
    if (buffer !== null) applyChange(write, [core.hints(pointer), buffer, null])
  }
}

function pageValue(adapter, overlay, pointer, page) {
  const key = core.bitfield(pointer, page, 0)
  return overlay === null ? adapter.get(key) : overlay._indexAndGet(adapter, key)
}

function copyPage(value) {
  if (typeof value === 'string') return b4a.from(value)
  if (value instanceof Uint8Array) return b4a.from(value)
  if (ArrayBuffer.isView(value)) {
    return b4a.from(new Uint8Array(value.buffer, value.byteOffset, value.byteLength))
  }
  return value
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

function bumpClearGeneration(db) {
  getOrder(db).clearGeneration++
}

function getOrder(db) {
  const state = db._state
  let order = state[ORDER]
  if (order === undefined) {
    order = { keys: new Map(), barrier: null, clearGeneration: 0 }
    state[ORDER] = order
  }
  return order
}

function reserve(db, keys, barrier) {
  const order = getOrder(db)
  const waits = new Set()
  const wait = (promise) => {
    if (promise) waits.add(promise)
  }

  if (barrier) {
    for (const promise of order.keys.values()) wait(promise)
  }
  wait(order.barrier)

  if (keys !== null) {
    for (const key of keys) wait(order.keys.get(key))
  }

  const entry = rrp()
  entry.order = order
  entry.keys = keys
  entry.barrier = barrier
  entry.waits = waits

  if (keys !== null) {
    for (const key of keys) order.keys.set(key, entry.promise)
  }
  if (barrier) order.barrier = entry.promise

  return entry
}

function release(entry) {
  entry.resolve()

  const order = entry.order
  if (entry.keys !== null) {
    for (const key of entry.keys) {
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
