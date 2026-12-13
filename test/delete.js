const test = require('brittle')
const b4a = require('b4a')
const crypto = require('hypercore-crypto')

const { create, writeBlocks, readBlocks, toArray } = require('./helpers')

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

  const View = require('../lib/view.js')
  const namespace = b4a.alloc(32, 11)
  const alias = { name: 'bee', namespace }
  const oldDiscoveryKey = crypto.randomBytes(32)
  const newDiscoveryKey = crypto.randomBytes(32)

  const old = await s.createCore({
    key: crypto.randomBytes(32),
    discoveryKey: oldDiscoveryKey,
    alias
  })
  await writeBlocks(old, 3)
  await old.close()

  const flush = View.flush
  const exclusive = View.exclusive

  // hold the old data pointer so the creation's lifecycle barrier cannot commit
  let releaseLock = null
  const lock = new Promise((resolve) => {
    releaseLock = resolve
  })
  const held = View.withLock(s.db, old.core.dataPointer, () => lock)

  let reachedCreate = null
  const createReserved = new Promise((resolve) => {
    reachedCreate = resolve
  })
  let reachedDelete = null
  const deleteReserved = new Promise((resolve) => {
    reachedDelete = resolve
  })

  View.flush = function (changes, db, owners) {
    const promise = flush(changes, db, owners)
    if (db === s.db) reachedCreate()
    return promise
  }

  View.exclusive = function (db, fn) {
    const promise = exclusive(db, fn)
    if (db === s.db) reachedDelete()
    return promise
  }

  let created = null
  let deleted = null

  try {
    created = s.createCore({
      key: crypto.randomBytes(32),
      discoveryKey: newDiscoveryKey,
      alias
    })

    // the creation has reserved its lifecycle barrier but cannot commit while held
    await reservedBefore(t, createReserved, created, 'creation')

    deleted = s.deleteCore(old.core)

    // the deletion barrier waits for both the creation and the held pointer
    await reservedBefore(t, deleteReserved, deleted, 'deletion')
  } finally {
    releaseLock()
    View.flush = flush
    View.exclusive = exclusive
    await held
    await Promise.allSettled([created, deleted].filter((promise) => promise !== null))
  }

  const newOwner = await created
  await deleted

  t.alike(await s.getAlias(alias), newDiscoveryKey, 'the new owner keeps its alias')
  t.is(await s.hasCore(newDiscoveryKey), true, 'the new owner survives')
  t.is(await s.hasCore(oldDiscoveryKey), false, 'the old core is gone')

  await writeBlocks(newOwner, 2)
  t.alike(await readBlocks(newOwner, 2), [b4a.from('block0'), b4a.from('block1')])
  t.alike(await s.getAlias(alias), newDiscoveryKey, 'the alias still resolves after a write')

  await newOwner.close()
})

function reservedBefore(t, reserved, pending, label) {
  return Promise.race([
    reserved.then(() => true),
    pending.then(
      () => false,
      () => false
    )
  ]).then((first) => t.ok(first, 'the ' + label + ' reserved before settling'))
}
