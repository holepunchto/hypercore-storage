const b4a = require('b4a')
const c = require('compact-encoding')
const flat = require('flat-tree')

const schema = require('../encoding/spec/hyperschema')
const { store, core, group } = require('./keys.js')
const hintsCodec = require('./hints.js')
const View = require('./view.js')

const CORESTORE_HEAD = schema.getEncoding('@corestore/head')
const CORESTORE_CORE = schema.getEncoding('@corestore/core')
const CORESTORE_GROUP = c.uint

const CORE_AUTH = schema.getEncoding('@core/auth')
const CORE_GROUP = schema.getEncoding('@core/group')
const CORE_SESSIONS = schema.getEncoding('@core/sessions')
const CORE_HEAD = schema.getEncoding('@core/head')
const CORE_TREE_NODE = schema.getEncoding('@core/tree-node')
const CORE_DEPENDENCY = schema.getEncoding('@core/dependency')

class CoreTX {
  constructor(core, db, view, changes, pointer = -1) {
    if (db.snapshotted) throw new Error('Cannot open core tx on snapshot')
    this.core = core
    this.db = db
    this.view = view
    this.changes = changes
    this.pointer = pointer // default data pointer whose tail this batch maintains
    // reservation keys: this core's shared keys and its own data namespace
    this.owner = ['c' + core.corePointer, 'd' + core.dataPointer]
  }

  _change(key, value, end, kind) {
    this.changes.push([key, value, end, this._tag(kind)])
  }

  // default-tagged intents may start a tail; named-session intents are overlay-only so
  // an explicit data pointer still sees their write order and maintains a committed tail
  _tag(kind, start = -1, end = -1) {
    const meta =
      this.pointer !== -1
        ? { pointer: this.pointer, kind }
        : { pointer: this.core.dataPointer, kind, overlay: true }

    if (kind === 'page') {
      meta.start = start
      meta.end = end
    }

    return meta
  }

  setAuth(auth) {
    this.changes.push([core.auth(this.core.corePointer), encode(CORE_AUTH, auth), null])
  }

  setSessions(sessions) {
    this.changes.push([core.sessions(this.core.corePointer), encode(CORE_SESSIONS, sessions), null])
  }

  setHead(head) {
    this._change(core.head(this.core.dataPointer), encode(CORE_HEAD, head), null, 'head')
  }

  deleteHead() {
    this._change(core.head(this.core.dataPointer), null, null, 'head')
  }

  setDependency(dep) {
    this.changes.push([core.dependency(this.core.dataPointer), encode(CORE_DEPENDENCY, dep), null])
  }

  setGroup(group) {
    this.changes.push([core.group(this.core.corePointer), encode(CORE_GROUP, group), null])
  }

  deleteGroup() {
    this.changes.push([core.group(this.core.corePointer), null, null])
  }

  setHints(hints) {
    this._change(core.hints(this.core.dataPointer), hintsCodec.encode(hints), null, 'hints')
  }

  putBlock(index, data) {
    this.changes.push([core.block(this.core.dataPointer, index), data, null])
  }

  deleteBlock(index) {
    this.changes.push([core.block(this.core.dataPointer, index), null, null])
  }

  deleteBlockRange(start, end) {
    this.changes.push([
      core.block(this.core.dataPointer, start),
      null,
      core.block(this.core.dataPointer, end === -1 ? Infinity : end)
    ])
  }

  putBitfieldPage(index, data) {
    const change = [core.bitfield(this.core.dataPointer, index, 0), data, null]
    this._pageChange(change, index, index + 1)
  }

  deleteBitfieldPage(index) {
    const change = [core.bitfield(this.core.dataPointer, index, 0), null, null]
    this._pageChange(change, index, index + 1)
  }

  deleteBitfieldPageRange(start, end) {
    const change = [
      core.bitfield(this.core.dataPointer, start, 0),
      null,
      core.bitfield(this.core.dataPointer, end === -1 ? Infinity : end, 0)
    ]
    this._pageChange(change, start, end === -1 ? Infinity : end)
  }

  _pageChange(change, start, end) {
    change.push(this._tag('page', start, end))
    this.changes.push(change)
  }

  putTreeNode(node) {
    this.changes.push([
      core.tree(this.core.dataPointer, node.index),
      encode(CORE_TREE_NODE, node),
      null
    ])
  }

  deleteTreeNode(index) {
    this.changes.push([core.tree(this.core.dataPointer, index), null, null])
  }

  deleteTreeNodeRange(start, end) {
    this.changes.push([
      core.tree(this.core.dataPointer, start),
      null,
      core.tree(this.core.dataPointer, end === -1 ? Infinity : end)
    ])
  }

  putUserData(key, value) {
    const buffer = typeof value === 'string' ? b4a.from(value) : value
    this.changes.push([core.userData(this.core.dataPointer, key), buffer, null])
  }

  deleteUserData(key) {
    this.changes.push([core.userData(this.core.dataPointer, key), null, null])
  }

  putMark(index, data) {
    this.changes.push([core.mark(this.core.dataPointer, index), data, null])
  }

  deleteMark(index) {
    this.changes.push([core.mark(this.core.dataPointer, index), null, null])
  }

  deleteMarkRange(start, end) {
    this.changes.push([
      core.mark(this.core.dataPointer, start),
      null,
      core.mark(this.core.dataPointer, end === -1 ? Infinity : end)
    ])
  }

  putLocal(key, value) {
    this.changes.push([core.local(this.core.dataPointer, key), value, null])
  }

  deleteLocal(key) {
    this.changes.push([core.local(this.core.dataPointer, key), null, null])
  }

  deleteLocalRange(start, end) {
    this.changes.push([
      core.local(this.core.dataPointer, start),
      null,
      end === null ? core.localEnd(this.core.dataPointer) : core.local(this.core.dataPointer, end)
    ])
  }

  putGroupUpdate(groupPtr, timestamp, key) {
    this.changes.push([group.entry(groupPtr, timestamp, this.core.corePointer), key, null])
  }

  deleteGroupUpdate(groupPtr, timestamp) {
    this.changes.push([group.entry(groupPtr, timestamp, this.core.corePointer), null, null])
  }

  flush() {
    const changes = this.changes
    if (changes === null) return Promise.resolve(!this.view)

    this.changes = null

    if (this.view) {
      this.view.apply(changes, this.owner)
      return Promise.resolve(false)
    }

    return View.flush(changes, this.db, this.owner)
  }
}

class CoreRX {
  constructor(core, db, view, treeCache, stats, fork) {
    this.core = core
    this.read = db.read({ autoDestroy: true })
    this.view = view
    this.treeCache = treeCache
    this.fork = fork
    this.stats = stats

    view.readStart()
  }

  static async getAuth(db, c) {
    return decode(CORE_AUTH, await db.get(core.auth(c.corePointer)))
  }

  async getAuth() {
    return decode(CORE_AUTH, await this.view.get(this.read, core.auth(this.core.corePointer)))
  }

  async getSessions() {
    return decode(
      CORE_SESSIONS,
      await this.view.get(this.read, core.sessions(this.core.corePointer))
    )
  }

  static async getHead(db, c) {
    return decode(CORE_HEAD, await db.get(core.head(c.dataPointer)))
  }

  async getHead() {
    return decode(CORE_HEAD, await this.view.get(this.read, core.head(this.core.dataPointer)))
  }

  async getDependency() {
    return decode(
      CORE_DEPENDENCY,
      await this.view.get(this.read, core.dependency(this.core.dataPointer))
    )
  }

  async getGroup() {
    return await decode(
      CORE_GROUP,
      await this.view.get(this.read, core.group(this.core.corePointer))
    )
  }

  static async getHints(db, c) {
    return hintsCodec.decode(await db.get(core.hints(c.dataPointer)))
  }

  async getHints() {
    return hintsCodec.decode(await this.view.get(this.read, core.hints(this.core.dataPointer)))
  }

  getBlock(index) {
    const dep = findBlockDependency(this.core.dependencies, index)
    const data = dep === null ? this.core.dataPointer : dep.dataPointer
    return this.view.get(this.read, core.block(data, index))
  }

  getBitfieldPage(index) {
    return this.view.get(this.read, core.bitfield(this.core.dataPointer, index, 0))
  }

  async _resolveTreeCache(key, promise, entry) {
    try {
      const value = decode(CORE_TREE_NODE, await promise)
      const cached = this.treeCache.get(key)

      // preflight is gone; no-op
      if (cached !== entry) return value

      if (value !== null) {
        // replace cached entry with value
        this.treeCache.set(key, { pending: null, value })
      } else {
        // discard non-existing values
        this.treeCache.delete(key)
      }

      return value
    } catch (err) {
      // cleanup
      const cached = this.treeCache.get(key)
      if (cached === entry) {
        this.treeCache.delete(key)
      }

      throw err
    }
  }

  async getTreeNode(index) {
    const dep = findTreeDependency(this.core.dependencies, index)
    const data = dep === null ? this.core.dataPointer : dep.dataPointer

    if (!this.treeCache || this.fork < 0) {
      if (this.stats !== null) this.stats.treeCache.skips++
      // no-cache
      return decode(CORE_TREE_NODE, await this.view.get(this.read, core.tree(data, index)))
    }

    const key = `${data}:${index}:${this.fork}`
    let entry = this.treeCache.get(key)
    if (entry) {
      if (entry.pending) {
        if (this.stats !== null) this.stats.treeCache.parallel++
        return entry.pending
      }

      if (this.stats !== null) this.stats.treeCache.hits++
      return entry.value
    }

    if (this.stats !== null) this.stats.treeCache.misses++

    const promise = this.view.get(this.read, core.tree(data, index))
    entry = { pending: null, value: null }
    entry.pending = this._resolveTreeCache(key, promise, entry)
    this.treeCache.set(key, entry)

    return entry.pending
  }

  async hasTreeNode(index) {
    return (await this.getTreeNode(index)) !== null
  }

  getUserData(key) {
    return this.view.get(this.read, core.userData(this.core.dataPointer, key))
  }

  getMark(index) {
    return this.view.get(this.read, core.mark(this.core.dataPointer, index))
  }

  getLocal(key) {
    return this.view.get(this.read, core.local(this.core.dataPointer, key))
  }

  tryFlush() {
    this.read.tryFlush()
    this._free()
  }

  destroy() {
    this.read.destroy()
    this._free()
  }

  _free() {
    if (this.view === null) return
    this.view.readStop()
    this.view = null
  }
}

class CorestoreTX {
  constructor(view) {
    this.view = view
    this.changes = []
  }

  // store head edits keep their ordering but never invalidate a lookup by themselves
  setHead(head) {
    this.changes.push([store.head(), encode(CORESTORE_HEAD, head), null, { kind: 'lifecycle' }])
  }

  setCoreHints(c, hints) {
    this.changes.push([
      core.hints(c.dataPointer),
      hintsCodec.encode(hints),
      null,
      { pointer: c.dataPointer, kind: 'hints' }
    ])
  }

  putCore(discoveryKey, ptr) {
    this.changes.push([
      store.core(discoveryKey),
      encode(CORESTORE_CORE, ptr),
      null,
      { kind: 'lifecycle', invalidate: true }
    ])
  }

  putCoreByAlias(alias, discoveryKey) {
    this.changes.push([store.coreByAlias(alias), discoveryKey, null])
  }

  putGroup(topic, groupPtr) {
    this.changes.push([group.topic(topic), encode(CORESTORE_GROUP, groupPtr), null])
  }

  deleteGroup(topic) {
    this.changes.push([group.topic(topic), null, null])
  }

  clear() {
    const [start, end] = store.clear()
    this.changes.push([start, null, end, { kind: 'lifecycle', clear: true, invalidate: true }])
  }

  apply() {
    if (this.changes === null) return
    this.view.apply(this.changes)
    this.changes = null
  }
}

class CorestoreRX {
  constructor(db, view) {
    this.read = db.read({ autoDestroy: true })
    this.view = view

    view.readStart()
  }

  async getHeadRaw(db) {
    return await this.view.get(this.read, store.head())
  }

  async getHead() {
    return decode(CORESTORE_HEAD, await this.view.get(this.read, store.head()))
  }

  async getCore(discoveryKey) {
    return decode(CORESTORE_CORE, await this.view.get(this.read, store.core(discoveryKey)))
  }

  getCoreByAlias(alias) {
    return this.view.get(this.read, store.coreByAlias(alias))
  }

  async getGroup(topic) {
    return decode(CORESTORE_GROUP, await this.view.get(this.read, group.topic(topic)))
  }

  tryFlush() {
    this.read.tryFlush()
    this._free()
  }

  destroy() {
    this.read.destroy()
    this._free()
  }

  _free() {
    if (this.view === null) return
    this.view.readStop()
    this.view = null
  }
}

module.exports = { CorestoreTX, CorestoreRX, CoreTX, CoreRX }

function findBlockDependency(dependencies, index) {
  for (let i = 0; i < dependencies.length; i++) {
    const dep = dependencies[i]
    if (index < dep.length) return dep
  }

  return null
}

function findTreeDependency(dependencies, index) {
  for (let i = 0; i < dependencies.length; i++) {
    const dep = dependencies[i]
    if (flat.rightSpan(index) <= (dep.length - 1) * 2) return dep
  }

  return null
}

function decode(enc, buffer) {
  if (buffer === null) return null
  return enc.decode({ start: 0, end: buffer.byteLength, buffer })
}

function encode(enc, m) {
  // TODO: use fancy slab for small messages
  const state = { start: 0, end: 0, buffer: null }
  enc.preencode(state, m)
  state.buffer = b4a.allocUnsafe(state.end)
  enc.encode(state, m)
  return state.buffer
}
