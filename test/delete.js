const test = require('brittle')
const b4a = require('b4a')
const crypto = require('hypercore-crypto')
const rrp = require('resolve-reject-promise')
const Storage = require('../')
const View = require('../lib/view.js')
const { core: coreKeys } = require('../lib/keys.js')

const {
  create,
  createSeedCore,
  writeBlocks,
  readBlocks,
  toArray,
  getAuth,
  getHints,
  putTail
} = require('./helpers')

test('deleteCore - removes the core, its blocks and its alias', async function (t) {
  const s = await create(t)
  t.teardown(() => s.close())

  const namespace = b4a.alloc(32, 1)
  const alias = { name: 'bee', namespace }
  const discoveryKey = crypto.randomBytes(32)

  const core = await s.createCore({ key: crypto.randomBytes(32), discoveryKey, alias })
  await writeBlocks(core, 5)

  t.alike(await s.getAlias(alias), discoveryKey, 'alias resolves before delete')

  await s.deleteCore(core.core)
  await core.close()

  t.is(await s.hasCore(discoveryKey), false, 'core record is gone')
  t.is(await s.getAlias(alias), null, 'alias is gone')
  t.alike(await toArray(s.createDiscoveryKeyStream(namespace)), [], 'namespace listing is empty')
  t.alike(await toArray(s.createDiscoveryKeyStream()), [], 'store listing is empty')
})

test('deleteCore - a deleted alias can be minted again', async function (t) {
  const s = await create(t)
  t.teardown(() => s.close())

  const namespace = b4a.alloc(32, 2)
  const alias = { name: 'bee', namespace }

  const first = await s.createCore({
    key: crypto.randomBytes(32),
    discoveryKey: crypto.randomBytes(32),
    alias
  })
  await writeBlocks(first, 3)
  await s.deleteCore(first.core)
  await first.close()

  const discoveryKey = crypto.randomBytes(32)
  const second = await s.createCore({ key: crypto.randomBytes(32), discoveryKey, alias })
  await writeBlocks(second, 2)

  t.alike(await s.getAlias(alias), discoveryKey, 'alias points at the new core')
  t.alike(await toArray(s.createDiscoveryKeyStream(namespace)), [discoveryKey])
  t.is((await readBlocks(second, 2)).length, 2)

  await second.close()
})

test('deleteCore - other aliases in the namespace survive', async function (t) {
  const s = await create(t)
  t.teardown(() => s.close())

  const namespace = b4a.alloc(32, 3)
  const cores = []

  for (let i = 0; i < 3; i++) {
    const discoveryKey = crypto.randomBytes(32)
    const core = await s.createCore({
      key: crypto.randomBytes(32),
      discoveryKey,
      alias: { name: 'core-' + i, namespace }
    })
    cores.push({ core, discoveryKey })
  }

  await s.deleteCore(cores[1].core.core)
  for (const { core } of cores) await core.close()

  t.is(await s.getAlias({ name: 'core-1', namespace }), null)
  t.alike(await s.getAlias({ name: 'core-0', namespace }), cores[0].discoveryKey)
  t.alike(await s.getAlias({ name: 'core-2', namespace }), cores[2].discoveryKey)
  t.is((await toArray(s.createDiscoveryKeyStream(namespace))).length, 2)
})

test('deleteAlias - drops the alias and leaves the core alone', async function (t) {
  const s = await create(t)
  const namespace = b4a.alloc(32, 7)
  const alias = { name: 'bee', namespace }
  const discoveryKey = b4a.alloc(32, 1)

  const core = await s.createCore({ key: crypto.randomBytes(32), discoveryKey, alias })
  await writeBlocks(core, 2)
  await core.close()

  t.is(
    await s.deleteAlias(alias, b4a.alloc(32, 9)),
    false,
    'a mismatching discovery key is refused'
  )
  t.alike(await s.getAlias(alias), discoveryKey, 'alias untouched')

  t.is(await s.deleteAlias(alias, discoveryKey), true)

  t.is(await s.getAlias(alias), null, 'alias is gone')
  t.is(await s.hasCore(discoveryKey), true, 'core record survives')
  t.alike(await toArray(s.createDiscoveryKeyStream()), [discoveryKey], 'core still listed')

  t.is(await s.deleteAlias(alias, discoveryKey), false, 'deleting a missing alias is a noop')

  await s.close()
})

test('deleteCore - an in-flight creation keeps the alias it just minted', async function (t) {
  const s = await create(t)
  t.teardown(() => s.close())
  const alias = { name: 'bee', namespace: b4a.alloc(32, 11) }
  const oldKey = crypto.randomBytes(32)
  const newKey = crypto.randomBytes(32)
  const old = await s.createCore({ key: crypto.randomBytes(32), discoveryKey: oldKey, alias })
  const lock = rrp()
  const held = View.exclusive(s.db, () => lock.promise)
  const createReserved = rrp()
  let createFlushed = false
  const restore = interceptViewFlush((changes, db) => {
    if (db !== s.db) return
    createFlushed = true
    createReserved.resolve()
  })
  let created = null
  let deleted = null
  try {
    created = s.createCore({ key: crypto.randomBytes(32), discoveryKey: newKey, alias })
    if (!(await waitForReservation(created, createReserved.promise))) {
      t.fail('creation did not reach reservation hook')
      return
    }
    t.ok(createFlushed, 'creation reserved before settling')
    deleted = s.deleteCore(old.core)
    lock.resolve()
    await Promise.all([created, deleted, held])
    t.alike(await s.getAlias(alias), newKey, 'new owner keeps its alias')
    t.is(await s.hasCore(newKey), true, 'new owner survives')
    t.is(await s.hasCore(oldKey), false, 'old core is gone')
  } finally {
    lock.resolve()
    restore()
    await held
    if (created !== null) await created.catch(() => {})
    if (deleted !== null) await deleted.catch(() => {})
  }
})

test('deletion reserves before a later reservation', async function (t) {
  for (const method of ['deleteCore', 'deleteSessions']) {
    const s = await create(t)
    t.teardown(() => s.close())
    const seed = method === 'deleteCore' ? 30 : 31
    const old = await createSeedCore(s, seed)
    await writeBlocks(old, 2)
    const named = method === 'deleteSessions' ? await old.createSession('named', null) : null
    if (named !== null) await writeBlocks(named, 2, { pre: 'named-' })
    const lock = rrp()
    const held = View.exclusive(s.db, () => lock.promise)
    let deleting = null
    try {
      deleting = method === 'deleteCore' ? s.deleteCore(old.core) : old.deleteSessions()
      const after = View.exclusive(s.db, async () => {
        if (method === 'deleteCore') {
          t.is(await s.hasCore(b4a.alloc(32, seed)), false, 'deleteCore applied first')
          t.alike(await readBlocks(old, 2), [null, null], 'old data is gone')
        } else {
          const rx = old.read()
          const sessions = rx.getSessions()
          rx.tryFlush()
          t.alike(await sessions, [], 'deleteSessions applied first')
          t.alike(await readBlocks(named, 2), [null, null], 'session data is gone')
        }
      })
      lock.resolve()
      await Promise.all([held, deleting, after])
    } finally {
      lock.resolve()
      await held
      if (deleting !== null) await deleting.catch(() => {})
    }
  }
})

test('deleteCore - a first-use deletion across clear keeps the recreated core', async function (t) {
  const A = await create(t)
  t.teardown(() => A.close())
  const key = b4a.alloc(32, 10)
  const old = await createSeedCore(A, 10)
  const ptr = old.core
  await old.close()
  const B = new Storage(A.rocks.session())
  const gate = rrp()
  const paused = rrp()
  const maybeRecover = B._maybeRecover
  let hooked = false
  let deleting = null
  let C = null
  let replacement = null
  try {
    B._maybeRecover = async function (view) {
      if (!hooked) {
        hooked = true
        paused.resolve()
        await gate.promise
      }
      return maybeRecover.call(this, view)
    }
    deleting = B.deleteCore(ptr)
    await Promise.race([paused.promise, deleting])
    t.ok(hooked, 'B paused in recovery hook')
    await A.clear()
    C = new Storage(A.rocks.session())
    replacement = await createSeedCore(C, 10)
    await writeBlocks(replacement, 1)
    await putTail(replacement, [4, 5, 6, 7], 8)
    t.is(replacement.core.corePointer, ptr.corePointer, 'C reused core pointer')
    t.is(replacement.core.dataPointer, ptr.dataPointer, 'C reused data pointer')
    gate.resolve()
    await deleting
    t.is(await A.hasCore(b4a.alloc(32, 10)), true, 'replacement record survives')
    const auth = await getAuth(replacement)
    t.ok(auth !== null && b4a.equals(auth.key, key), 'replacement identity survives')
    const hints = await getHints(replacement)
    t.is(hints === null ? null : hints.tailContiguousLength, 4, 'replacement tail survives')
    t.alike(await readBlocks(replacement, 1), [b4a.from('block0')], 'replacement data survives')
  } finally {
    gate.resolve()
    B._maybeRecover = maybeRecover
    if (deleting !== null) await deleting.catch(() => {})
    await Promise.allSettled([replacement, C, B].filter(Boolean).map((x) => x.close()))
  }
})

test('deleteSessions - clear first leaves no orphan metadata', async function (t) {
  const s = await create(t)
  const old = await createSeedCore(s, 21)
  await old.createSession('named', null)
  const ptr = old.core
  const lock = rrp()
  const held = View.exclusive(s.db, () => lock.promise)
  const clearReserved = rrp()
  let clearSeen = false
  const restore = interceptViewFlush((changes, db) => {
    if (db !== s.db || !changes || !changes.some((c) => c[3] && c[3].clear)) return
    clearSeen = true
    clearReserved.resolve()
  })
  let clearing = null
  let deleting = null
  try {
    clearing = s.clear()
    if (!(await waitForReservation(clearing, clearReserved.promise))) {
      t.fail('clear did not reach reservation hook')
      return
    }
    t.ok(clearSeen, 'clear reserved before deletion')
    deleting = old.deleteSessions()
    lock.resolve()
    const [, clear, del] = await Promise.allSettled([held, clearing, deleting])
    t.is(clear.status, 'fulfilled', 'clear succeeded')
    t.is(del.status, 'fulfilled', 'deletion resolved harmlessly')
    t.is(await s.db.get(coreKeys.sessions(ptr.corePointer)), null, 'no orphan session metadata')
  } finally {
    lock.resolve()
    restore()
    await Promise.allSettled([held, clearing, deleting])
    await s.close().catch(() => {})
  }
})

async function waitForReservation(pending, reserved) {
  let timer = null
  try {
    return await Promise.race([
      reserved.then(() => true),
      pending.then(() => false),
      new Promise((resolve) => {
        timer = setTimeout(() => resolve(false), 1000)
      })
    ])
  } finally {
    clearTimeout(timer)
  }
}

function interceptViewFlush(onMatch) {
  const flush = View.flush
  View.flush = function (changes, db, owners) {
    onMatch(changes, db)
    return flush(changes, db, owners)
  }
  return () => {
    View.flush = flush
  }
}
