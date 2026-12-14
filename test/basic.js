const test = require('brittle')
const b4a = require('b4a')
const tmp = require('test-tmp')
const rrp = require('resolve-reject-promise')
const Storage = require('../')
const {
  create,
  createSeedCore,
  writeBlocks,
  readBlocks,
  getHead,
  getHints,
  getBitfieldPages,
  tailPage,
  tailHead,
  putTail,
  interceptBatchFlush
} = require('./helpers')
const { core: keys } = require('../lib/keys.js')
const { CorestoreTX } = require('../lib/tx.js')
const hintsCodec = require('../lib/hints.js')

test('make storage and core', async function (t) {
  const s = await create(t)

  t.is(await s.hasCore(b4a.alloc(32)), false)
  t.is(await s.resumeCore(b4a.alloc(32)), null)

  const c = await s.createCore({ key: b4a.alloc(32), discoveryKey: b4a.alloc(32) })

  t.is(await s.hasCore(b4a.alloc(32)), true)

  await c.close()

  t.is(await s.hasCore(b4a.alloc(32)), true)

  const r = await s.resumeCore(b4a.alloc(32))

  t.ok(!!r)

  await r.close()
  await s.close()
})

test('onresume hook fires for existing and missing cores', async function (t) {
  const resumed = []
  const s = new Storage(await tmp(t), { onresume: (discoveryKey) => resumed.push(discoveryKey) })

  t.is(await s.resumeCore(b4a.alloc(32, 1)), null)
  t.alike(resumed, [b4a.alloc(32, 1)])

  const c = await s.createCore({ key: b4a.alloc(32), discoveryKey: b4a.alloc(32) })
  await c.close()

  const r = await s.resumeCore(b4a.alloc(32))
  t.ok(!!r)
  t.alike(resumed, [b4a.alloc(32, 1), b4a.alloc(32)])

  await r.close()
  await s.close()
})

test('make many in parallel', async function (t) {
  const s = await create(t)

  const all = []
  for (let i = 0; i < 50; i++) {
    const c = s.createCore({
      key: b4a.alloc(32, i),
      discoveryKey: b4a.alloc(32, i)
    })
    all.push(c)
  }

  const cores = await Promise.all(all)
  const ptrs = new Set()

  for (const c of cores) {
    ptrs.add(c.core.corePointer)
  }

  // all unique allocations
  t.is(ptrs.size, cores.length)

  await s.setRecovering()

  for (const c of cores) await c.close()

  await s.close()
})

test('first core created is the default core', async function (t) {
  const s = await create(t)

  t.is(await s.getDefaultDiscoveryKey(), null)
  const c = await s.createCore({ key: b4a.alloc(32), discoveryKey: b4a.alloc(32) })

  t.alike(await s.getDefaultDiscoveryKey(), b4a.alloc(32))

  const c1 = await s.createCore({
    key: b4a.alloc(32, 1),
    discoveryKey: b4a.alloc(32, 1)
  })

  t.alike(await s.getDefaultDiscoveryKey(), b4a.alloc(32))

  await c.close()
  await c1.close()
  await s.close()
})

test('first core created is the default core', async function (t) {
  const s = await create(t)

  t.is(await s.getDefaultDiscoveryKey(), null)
  const c = await s.createCore({
    key: b4a.alloc(32, 1),
    discoveryKey: b4a.alloc(32, 2)
  })

  t.alike(await s.getDefaultDiscoveryKey(), b4a.alloc(32, 2))
  t.alike(await s.getAuth(b4a.alloc(32, 3)), null)

  const auth = await s.getAuth(b4a.alloc(32, 2))

  t.alike(auth, {
    key: b4a.alloc(32, 1),
    discoveryKey: b4a.alloc(32, 2),
    manifest: null,
    keyPair: null,
    encryptionKey: null
  })

  await c.close()
  await s.close()
})

test('write during close', async function (t) {
  const s = await create(t)

  t.is(await s.getDefaultDiscoveryKey(), null)
  const c = await s.createCore({
    key: b4a.alloc(32, 1),
    discoveryKey: b4a.alloc(32, 2)
  })

  const w = c.write()
  w.putUserData('test', b4a.alloc(1))
  const closing = c.close()
  try {
    await w.flush()
  } catch {
    t.pass('should fail')
  }
  await closing
  await s.close()
})

test('audit v0 cores', async function (t) {
  const s = await create(t)

  const all = []
  for (let i = 0; i < 35; i++) {
    const c = s.createCore({
      key: b4a.alloc(32, i),
      discoveryKey: b4a.alloc(32, i)
    })
    all.push(c)
  }

  const cores = await Promise.all(all)
  const ptrs = new Set()

  for (const c of cores) {
    ptrs.add(c.core.corePointer)
  }

  // all unique allocations
  t.is(ptrs.size, cores.length)

  const manifest = {
    version: 0,
    hash: 'blake2b',
    allowPatch: false,
    prologue: null,
    quorum: 1,
    signers: [
      {
        signature: 'ed25519',
        namespace: b4a.alloc(32, 0),
        publicKey: b4a.alloc(32, 0)
      }
    ],
    linked: []
  }

  let i = 0
  for (const c of cores) {
    const tx = c.write()
    tx.setAuth({
      key: b4a.alloc(32, 0),
      discoveryKey: b4a.alloc(32, i++),
      manifest,
      keyPair: null,
      encryptionKey: null
    })
    await tx.flush()
  }

  await s.audit()

  for (const c of cores) {
    const rx = c.read()
    const authPromise = rx.getAuth()
    rx.tryFlush()
    const { manifest } = await authPromise
    if (manifest.linked !== null) {
      t.fail('manifest.linked should be null')
      break
    }
  }

  for (const c of cores) await c.close()

  await s.close()
})

test('can get info from store efficiently', async function (t) {
  const s = await create(t)
  const dkeys = []

  for (let i = 0; i < 5; i++) {
    const discoveryKey = b4a.alloc(32, i)
    const c = await s.createCore({
      key: b4a.alloc(32, i),
      discoveryKey
    })

    dkeys.push(discoveryKey)

    const w = c.write()

    w.setHead({
      fork: 0,
      length: i,
      rootHash: b4a.alloc(32),
      signature: null
    })

    await w.flush()
  }

  {
    const heads = await s.getInfos(dkeys)
    t.alike(
      heads.map((x) => x.head.length),
      [0, 1, 2, 3, 4]
    )
    t.alike(heads[2].hints, {
      contiguousLength: 0,
      remoteContiguousLength: 0,
      recovering: 0,
      tailContiguousLength: 0
    })
  }

  {
    const heads = await s.getInfos(dkeys.concat(b4a.alloc(32, 'nope')))
    t.alike(
      heads.map((x) => x === null),
      [false, false, false, false, false, true]
    )
  }

  {
    const head = await s.getInfo(dkeys[2], { hints: false })
    t.alike(head, {
      discoveryKey: dkeys[2],
      core: head.core, // dont wanna over assert this one
      auth: {
        key: b4a.alloc(32, 2),
        discoveryKey: b4a.alloc(32, 2),
        manifest: null,
        keyPair: null,
        encryptionKey: null
      },
      head: {
        fork: 0,
        length: 2,
        rootHash: b4a.alloc(32, 0),
        signature: null,
        timestamp: 0
      },
      hints: null
    })
  }

  await s.close()
})

test('deleteCore removes all of its data and leaves other cores alone', async function (t) {
  const s = await create(t)

  const a = await s.createCore({ key: b4a.alloc(32, 1), discoveryKey: b4a.alloc(32, 1) })
  const b = await s.createCore({ key: b4a.alloc(32, 2), discoveryKey: b4a.alloc(32, 2) })

  await writeBlocks(a, 3)
  await writeBlocks(b, 3)

  const named = await a.createSession('named', null)
  await writeBlocks(named, 2, { pre: 'named-' })

  const ptr = a.core
  const namedDataPointer = named.core.dataPointer

  await named.close()
  await a.close()

  await s.deleteCore(ptr)

  t.is(await s.hasCore(b4a.alloc(32, 1)), false)
  t.is(await count(s, keys.core(ptr.corePointer), keys.core(ptr.corePointer + 1)), 0)
  t.is(await count(s, keys.data(ptr.dataPointer), keys.data(ptr.dataPointer + 1)), 0)
  t.is(await count(s, keys.data(namedDataPointer), keys.data(namedDataPointer + 1)), 0)

  t.alike(await readBlocks(b, 3), [b4a.from('block0'), b4a.from('block1'), b4a.from('block2')])

  await b.close()
  await s.close()
})

async function count(s, gte, lt) {
  let n = 0
  for await (const _ of s.db.iterator({ gte, lt })) n++
  return n
}

test('opts are passed down', async function (t) {
  // all set to non-defaults
  const s = new Storage(await tmp(t), {
    blobFileSize: 128 * 1024 * 1024,
    tableCacheIndexAndFilterBlocks: false,
    optimizeFiltersForMemory: true,
    blockCache: false,
    blobGarbageCollectionAgeCutOff: 0.5,
    blobGarbageCollectionForceThreshold: 0.8,
    writeBufferSize: 32 * 1024 * 1024,
    periodicCompactionSeconds: 3600,
    enableBlobDirectWrite: true,
    blobDirectWritePartitions: 4,
    allowConcurrentMemtableWrite: false // required by enableBlobDirectWrite
  })

  const o = s.db.defaultColumnFamily._options

  t.is(o.blobFileSize, 128 * 1024 * 1024)
  t.is(o.tableCacheIndexAndFilterBlocks, false)
  t.is(o.optimizeFiltersForMemory, true)
  t.is(o.blockCache, false)
  t.is(o.blobGarbageCollectionAgeCutOff, 0.5)
  t.is(o.blobGarbageCollectionForceThreshold, 0.8)
  t.is(o.writeBufferSize, 32 * 1024 * 1024)
  t.is(o.periodicCompactionSeconds, 3600)
  t.is(o.enableBlobDirectWrite, true)
  t.is(o.blobDirectWritePartitions, 4)

  const c = await s.createCore({ key: b4a.alloc(32), discoveryKey: b4a.alloc(32) })

  await writeBlocks(c, 2)
  t.alike(await readBlocks(c, 2), [b4a.from('block0'), b4a.from('block1')])

  await c.close()
  await s.close()
})

const LEGACY_HINTS = b4a.from('07020304', 'hex')
const LEGACY_FIELDS = { contiguousLength: 2, remoteContiguousLength: 3, recovering: 4 }

function rawHints(storage, pointer) {
  return storage.db.get(keys.hints(pointer))
}

async function rawTail(storage, pointer) {
  const buffer = await rawHints(storage, pointer)
  return buffer === null ? undefined : hintsCodec.decode(buffer).tailContiguousLength
}

test('legacy hints stay unknown until a default edit and survive reopen', async function (t) {
  const dir = await tmp(t)
  const discoveryKey = b4a.alloc(32, 85)
  const s = new Storage(dir)
  t.teardown(() => s.close())
  const core = await createSeedCore(s, 85)
  const pointer = core.core.dataPointer
  await putTail(core, [5, 6, 7], 8)
  await s.db.put(keys.hints(pointer), LEGACY_HINTS)
  await createSeedCore(s, 86)
  t.is((await s.getInfo(b4a.alloc(32, 86))).hints.tailContiguousLength, 0, 'new default is zero')
  const before = s.db.stats.writeBatches
  const single = await s.getInfo(discoveryKey)
  const duplicates = (await s.getInfos([discoveryKey, discoveryKey])).map((x) => x.hints)
  t.alike(single.hints, LEGACY_FIELDS, 'single lookup keeps legacy fields')
  t.alike(duplicates, [LEGACY_FIELDS, LEGACY_FIELDS], 'duplicate stays unknown')
  t.is(s.db.stats.writeBatches, before, 'reads write nothing')
  t.ok(b4a.equals(await rawHints(s, pointer), LEGACY_HINTS), 'reads keep legacy bytes')
  const editedFields = { contiguousLength: 6, remoteContiguousLength: 1, recovering: 0 }
  const meta = core.write()
  meta.setHints(editedFields)
  await meta.flush()
  let info = await s.getInfo(discoveryKey)
  t.alike(info.hints, editedFields, 'hints-only edit stays unknown')
  const beforeBlock = await rawHints(s, pointer)
  const block = core.write()
  block.putBlock(0, b4a.from('block'))
  await block.flush()
  t.ok(b4a.equals(await rawHints(s, pointer), beforeBlock), 'block-only edit leaves hints')
  await putTail(core, [4, 5, 6, 7])
  info = await s.getInfo(discoveryKey)
  t.alike(info.hints, { ...editedFields, tailContiguousLength: 4 }, 'first page edit derives tail')
  await s.close()
  const reopened = new Storage(dir)
  t.teardown(() => reopened.close())
  const resumed = await reopened.resumeCore(discoveryKey)
  t.is((await getHints(resumed)).tailContiguousLength, 4, 'resume preserves the tail')
  await putTail(resumed, [5, 6, 7])
  t.is((await getHints(resumed)).tailContiguousLength, 3, 'resumed default keeps deriving')
})

test('submitted writes before close keep order and derived hints', async function (t) {
  const dir = await tmp(t)
  const s = new Storage(dir)
  const a = await createSeedCore(s, 42)
  const firstBlock = a.write()
  firstBlock.putBlock(0, b4a.from('first'))
  const secondBlock = a.write()
  secondBlock.putBlock(0, b4a.from('second'))
  const page = tailPage([5, 6, 7, 8])
  const b = await createSeedCore(s, 43)
  const first = b.write()
  first.putBitfieldPage(0, page)
  first.setHead(tailHead(8))
  const second = b.write()
  second.setHead(tailHead(9))
  second.setHints({ contiguousLength: 8 })
  const flushed = await Promise.all([
    firstBlock.flush(),
    secondBlock.flush(),
    first.flush(),
    second.flush(),
    a.close(),
    b.close()
  ])
  t.alike(flushed.slice(0, 4), [true, true, true, true], 'submitted flushes resolved')
  await s.close()
  const reopened = new Storage(dir)
  const resumedA = await reopened.resumeCore(b4a.alloc(32, 42))
  t.alike(await readBlocks(resumedA, 1), [b4a.from('second')], 'later block write won')
  const resumedB = await reopened.resumeCore(b4a.alloc(32, 43))
  t.is((await getHead(resumedB)).length, 9, 'queued head committed')
  const hints = await getHints(resumedB)
  t.is(hints.contiguousLength, 8, 'queued hints committed')
  t.is(hints.tailContiguousLength, 4, 'derived from committed page after close')
  t.ok(b4a.equals((await getBitfieldPages(resumedB, 1))[0], page), 'earlier page committed')
  await reopened.close()
})

test('a failed submission cannot release the predecessor order', async function (t) {
  const s = await create(t)
  t.teardown(() => s.close())
  const core = await createSeedCore(s, 44)
  const sibling = await s.resumeCore(b4a.alloc(32, 44))
  await sibling.close()
  const entered = rrp()
  const gate = rrp()
  let gated = false
  let laterStarted = false
  const restore = interceptBatchFlush(core.db, (batch, flush) => {
    if (gated) {
      laterStarted = true
      return flush()
    }
    gated = true
    entered.resolve()
    return gate.promise.then(flush)
  })
  const flushes = []
  try {
    const first = core.write()
    first.putBlock(0, b4a.from('first'))
    const firstFlush = first.flush()
    flushes.push(firstFlush)
    await Promise.race([entered.promise, firstFlush])
    t.ok(gated, 'first physical flush intercepted')
    const middle = sibling.write()
    middle.putBlock(0, b4a.from('middle'))
    await t.exception(middle.flush(), /RocksDB session is closed/)
    const later = core.write()
    later.putBlock(0, b4a.from('second'))
    flushes.push(later.flush())
    await new Promise((resolve) => setImmediate(resolve))
    t.is(laterStarted, false, 'later write waits for held predecessor')
  } finally {
    gate.resolve()
    restore()
    await Promise.allSettled(flushes)
  }
  t.alike(await Promise.all(flushes), [true, true], 'held and later flushes resolved')
  t.alike(await readBlocks(core, 1), [b4a.from('second')], 'later submission committed last')
})

test('a same-batch clear drops the old tail unless reseeded', async function (t) {
  for (const [seed, recovering, reseed] of [
    [67, 1234, true],
    [68, 4321, false]
  ]) {
    const s = await create(t)
    t.teardown(() => s.close())
    const core = await createSeedCore(s, seed)
    const discoveryKey = b4a.alloc(32, seed)
    const pointer = core.core.dataPointer
    await putTail(core, [5, 6, 7], 8)
    const before = s.db.stats.writeBatches
    const view = await s._enter()
    try {
      const clear = new CorestoreTX(view)
      clear.clear()
      clear.apply()
      if (reseed) await s._create(view, { key: b4a.alloc(32, seed), discoveryKey })
      await s._flushRecovering(recovering, view, [discoveryKey])
    } finally {
      await s._exit()
    }
    t.is(s.db.stats.writeBatches, before + 1, 'one physical batch')
    const hints = hintsCodec.decode(await rawHints(s, pointer))
    t.alike(
      [hints.tailContiguousLength, hints.recovering],
      [reseed ? 0 : undefined, recovering],
      reseed ? 'seed wins over rewrite' : 'clear drops tail'
    )
  }
})

test('a shared named tail is maintained through the same data pointer', async function (t) {
  const s = await create(t)
  t.teardown(() => s.close())
  const parentKey = b4a.alloc(32, 70)
  const parent = await s.createCore({ key: parentKey, discoveryKey: parentKey })
  const named = await parent.createSession('named', null)
  const pointer = named.core.dataPointer
  await putTail(named, [5, 6, 7], 8)
  const discoveryKey = b4a.alloc(32, 71)
  const ptrs = { corePointer: 70, dataPointer: pointer }
  const shared = await s.createCore({ key: discoveryKey, discoveryKey, core: ptrs })
  t.is((await s.getInfo(discoveryKey)).hints, null, 'read does not publish named tail')
  t.is(await rawHints(s, pointer), null, 'reads leave named pointer private')
  const seed = shared.write()
  seed.setHead(tailHead(8))
  await seed.flush()
  t.is(await rawTail(s, pointer), 3, 'default write establishes shared tail')
  t.is((await s.getInfo(parentKey)).hints.tailContiguousLength, 0, 'parent stays isolated')
  const clear = named.write()
  clear.deleteBitfieldPage(0)
  await clear.flush()
  t.is(await rawTail(s, pointer), 0, 'named clear corrects raw tail')
  await putTail(named, [0], 1)
  t.is(await rawTail(s, pointer), 1, 'growth from known zero')
  const head = named.write()
  head.setHead(tailHead(3))
  await head.flush()
  t.is(await rawTail(s, pointer), 0, 'named head edit corrects tail')
  const fields = { contiguousLength: 6, remoteContiguousLength: 1, recovering: 0 }
  const hintsTx = named.write()
  hintsTx.setHints({ ...fields, tailContiguousLength: 98 })
  await hintsTx.flush()
  const stored = hintsCodec.decode(await rawHints(s, pointer))
  t.alike(stored, { ...fields, tailContiguousLength: 0 }, 'named hints cannot forge tail')
  const resumed = await parent.resumeSession('named')
  await putTail(resumed, [0, 1], 2)
  t.is(await rawTail(s, pointer), 2, 'resumed named handle keeps tail')
  await Promise.all([resumed.close(), shared.close(), named.close()])
  await parent.createSession('named', null)
  t.is(await rawTail(s, pointer), 0, 'recreated session clears tail')
})
