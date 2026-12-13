const test = require('brittle')
const b4a = require('b4a')
const tmp = require('test-tmp')
const path = require('path')
const RocksDB = require('rocksdb-native')
const Storage = require('../')
const { create, writeBlocks, readBlocks, getHints, tailPage, tailHead } = require('./helpers')
const { core: keys } = require('../lib/keys.js')
const { CorestoreTX } = require('../lib/tx.js')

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
  }

  {
    const heads = await s.getInfos(dkeys.concat(b4a.alloc(32, 'nope')))
    t.alike(
      heads.map((x) => x === null),
      [false, false, false, false, false, true]
    )
  }

  {
    const head = await s.getInfo(dkeys[2])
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
      head: { fork: 0, length: 2, rootHash: b4a.alloc(32, 0), signature: null, timestamp: 0 },
      hints: {
        contiguousLength: 0,
        remoteContiguousLength: 0,
        recovering: 0,
        tailContiguousLength: 0
      }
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

test('default tail survives reopen and resumes maintenance', async function (t) {
  const dir = await tmp(t)
  const discoveryKey = b4a.alloc(32, 41)

  {
    const s = new Storage(dir)
    const core = await s.createCore({ key: b4a.alloc(32, 41), discoveryKey })
    const tx = core.write()
    tx.putBitfieldPage(0, tailPage(new Set([5, 6, 7])))
    tx.setHead({ fork: 0, length: 8, rootHash: b4a.alloc(32), signature: null })
    await tx.flush()
    t.is((await getHints(core)).tailContiguousLength, 3, 'sanity check')
    await core.close()
    await s.close()
  }

  {
    const s = new Storage(dir)
    const core = await s.resumeCore(discoveryKey)
    t.is((await getHints(core)).tailContiguousLength, 3, 'resume preserves the tail')

    const tx = core.write()
    tx.putBitfieldPage(0, tailPage(new Set([4, 5, 6, 7])))
    await tx.flush()
    t.is((await getHints(core)).tailContiguousLength, 4, 'resumed default keeps deriving')

    await core.close()
    await s.close()
  }
})

test('writes submitted before close are retained', async function (t) {
  const dir = await tmp(t)
  const discoveryKey = b4a.alloc(32, 42)

  {
    const s = new Storage(dir)
    const core = await s.createCore({ key: b4a.alloc(32, 42), discoveryKey })

    const first = core.write()
    first.putBlock(0, b4a.from('first'))
    const firstFlush = first.flush()

    const second = core.write()
    second.putBlock(0, b4a.from('second'))
    const secondFlush = second.flush()

    const closing = core.close()
    const results = await Promise.all([firstFlush, secondFlush, closing])
    t.is(results[0], true, 'the first flush resolved true')
    t.is(results[1], true, 'the second flush resolved true')
    await s.close()
  }

  {
    const s = new Storage(dir)
    const core = await s.resumeCore(discoveryKey)
    const rx = core.read()
    const blockPromise = rx.getBlock(0)
    rx.tryFlush()
    t.is(b4a.toString(await blockPromise), 'second', 'the later submitted write won')
    await core.close()
    await s.close()
  }
})

test('a queued derived write keeps its base and tail across close', async function (t) {
  const dir = await tmp(t)
  const discoveryKey = b4a.alloc(32, 43)
  // bit 8 is above the first head but on the committed page, so only a real committed
  // page read after close can derive tail 4 for the queued head of 9
  const page = tailPage(new Set([5, 6, 7, 8]))

  {
    const s = new Storage(dir)
    const core = await s.createCore({ key: b4a.alloc(32, 43), discoveryKey })

    const first = core.write()
    first.putBitfieldPage(0, page)
    first.setHead(tailHead(8))
    const firstFlush = first.flush()

    const second = core.write()
    second.setHead(tailHead(9))
    second.setHints({ contiguousLength: 8 })
    const secondFlush = second.flush()

    const closing = core.close()
    const results = await Promise.all([firstFlush, secondFlush, closing])
    t.is(results[0], true, 'the first flush resolved true')
    t.is(results[1], true, 'the queued flush resolved true')
    await s.close()
  }

  {
    const s = new Storage(dir)
    const core = await s.resumeCore(discoveryKey)
    const rx = core.read()
    const headPromise = rx.getHead()
    const hintsPromise = rx.getHints()
    const pagePromise = rx.getBitfieldPage(0)
    rx.tryFlush()

    t.is((await headPromise).length, 9, 'the queued head committed')
    const hints = await hintsPromise
    t.is(hints.contiguousLength, 8, 'the queued hints committed')
    t.is(hints.tailContiguousLength, 4, 'derived from the committed page after close')
    t.ok(b4a.equals(await pagePromise, page), 'the earlier page committed')

    await core.close()
    await s.close()
  }
})

test('a failed submission cannot release the predecessor order', async function (t) {
  const dir = await tmp(t)
  const discoveryKey = b4a.alloc(32, 44)

  const s = new Storage(dir)
  t.teardown(async () => {
    await s.close()
  })

  const core = await s.createCore({ key: b4a.alloc(32, 44), discoveryKey })
  const sibling = await s.resumeCore(discoveryKey)
  await sibling.close()

  // gate the first submitted physical flush so the predecessor stays in flight
  const write = core.db.write.bind(core.db)
  let gateEntered
  let releaseGate
  const entered = new Promise((resolve) => {
    gateEntered = resolve
  })
  const gate = new Promise((resolve) => {
    releaseGate = resolve
  })
  let gated = false

  core.db.write = (opts) => {
    const batch = write(opts)
    if (gated) return batch
    gated = true
    const flush = batch.flush.bind(batch)
    batch.flush = () => {
      delete batch.flush
      gateEntered()
      return gate.then(() => flush())
    }
    return batch
  }

  let firstFlush = null
  let laterFlush = null

  try {
    const first = core.write()
    first.putBlock(0, b4a.from('first'))
    firstFlush = first.flush()
    await entered

    // a submission on a closed sibling session fails while preparing its batch
    const middle = sibling.write()
    middle.putBlock(0, b4a.from('middle'))
    await t.exception(middle.flush(), /RocksDB session is closed/)

    // the later write must stay behind the held same-pointer predecessor
    let laterStarted = false
    const observe = core.db.write.bind(core.db)
    core.db.write = (opts) => {
      const batch = observe(opts)
      const flush = batch.flush.bind(batch)
      batch.flush = () => {
        delete batch.flush
        laterStarted = true
        return flush()
      }
      return batch
    }

    const later = core.write()
    later.putBlock(0, b4a.from('second'))
    laterFlush = later.flush()
    t.is(laterStarted, false, 'the later write cannot start before the held predecessor')
  } finally {
    releaseGate()
    core.db.write = write
    if (firstFlush !== null) await firstFlush.catch(() => {})
    if (laterFlush !== null) await laterFlush.catch(() => {})
  }

  const [firstResult, laterResult] = await Promise.all([firstFlush, laterFlush])
  t.is(firstResult, true, 'the held flush resolved true')
  t.is(laterResult, true, 'the later flush resolved true')

  const rx = core.read()
  const blockPromise = rx.getBlock(0)
  rx.tryFlush()
  t.is(b4a.toString(await blockPromise), 'second', 'the later submission is committed last')

  await core.close()
  await s.close()
})

const hintsCodec = require('../lib/hints.js')

const LEGACY_HINTS = b4a.from('07020304', 'hex')

function rawHints(storage, pointer) {
  const read = storage.db.read({ autoDestroy: true })
  const promise = read.get(keys.hints(pointer))
  read.tryFlush()
  return promise
}

function rawTail(buffer) {
  return buffer === null ? undefined : hintsCodec.decode(buffer).tailContiguousLength
}

async function putRawHints(storage, pointer, buffer) {
  const tx = storage.db.write({ autoDestroy: true })
  tx.tryPut(keys.hints(pointer), buffer)
  await tx.flush()
}

function isBitfieldKey(key, pointer) {
  const start = b4a.from(keys.data(pointer))
  const end = b4a.from(keys.data(pointer + 1))
  const sample = b4a.from(keys.bitfield(pointer, 0, 0))
  const prefix = sample.subarray(0, sample.length - 2)

  return (
    b4a.compare(key, start) >= 0 &&
    b4a.compare(key, end) < 0 &&
    key.length >= prefix.length &&
    b4a.compare(key.subarray(0, prefix.length), prefix) === 0
  )
}

function interceptSnapshotReads(storage, onKey) {
  const snapshot = storage.db.snapshot.bind(storage.db)

  storage.db.snapshot = function (...args) {
    const session = snapshot(...args)
    const read = session.read.bind(session)

    session.read = function (opts) {
      const batch = read(opts)
      const get = batch.get.bind(batch)

      batch.get = function (key) {
        const wait = onKey(key)
        const promise = get(key)
        if (wait === null || wait === undefined) return promise
        return promise.then(async (value) => {
          await wait
          return value
        })
      }

      return batch
    }

    return session
  }

  return function restore() {
    storage.db.snapshot = snapshot
  }
}

function trackPageReads(storage, pointers) {
  const counts = new Map()
  for (const pointer of pointers) counts.set(pointer, 0)

  const restore = interceptSnapshotReads(storage, (key) => {
    for (const pointer of pointers) {
      if (isBitfieldKey(key, pointer)) {
        counts.set(pointer, counts.get(pointer) + 1)
        break
      }
    }
    return null
  })

  return { counts, restore }
}

async function seedSuffixCore(s, seed, { legacy = true } = {}) {
  const discoveryKey = b4a.alloc(32, seed)
  const core = await s.createCore({ key: b4a.alloc(32, seed), discoveryKey })
  const pointer = core.core.dataPointer

  const tx = core.write()
  tx.putBitfieldPage(0, tailPage(new Set([5, 6, 7])))
  tx.setHead(tailHead(8))
  await tx.flush()

  if (legacy) await putRawHints(s, pointer, LEGACY_HINTS)

  return { core, discoveryKey, pointer }
}

test('getInfo backfills a missing tail across a page boundary', async (t) => {
  const dir = await tmp(t)
  const discoveryKey = b4a.alloc(32, 50)
  let pointer = -1

  {
    const s = new Storage(dir)
    const core = await s.createCore({ key: b4a.alloc(32, 50), discoveryKey })
    pointer = core.core.dataPointer

    // the last bit of page 0 is set, everything below it except bit 32766
    const first = b4a.alloc(4096, 0xff)
    first[32766 >> 3] &= ~(1 << (32766 & 7))

    const second = b4a.alloc(4096)
    second[0] = 3

    const tx = core.write()
    tx.putBitfieldPage(0, first)
    tx.putBitfieldPage(1, second)
    tx.setHead(tailHead(32770))
    await tx.flush()

    await putRawHints(s, pointer, LEGACY_HINTS)

    const info = await s.getInfo(discoveryKey)
    t.alike(
      info.hints,
      {
        contiguousLength: 2,
        remoteContiguousLength: 3,
        recovering: 4,
        tailContiguousLength: 3
      },
      'the suffix crosses the page boundary'
    )
    t.is((await getHints(core)).tailContiguousLength, 3, 'the raw hint was backfilled')

    await core.close()
    await s.close()
  }

  {
    const s = new Storage(dir)
    const track = trackPageReads(s, [pointer])
    let info = null

    try {
      info = await s.getInfo(discoveryKey)
    } finally {
      track.restore()
    }

    t.is(info.hints.tailContiguousLength, 3, 'the persisted hint survives reopen')
    t.is(hintsCodec.decode(await rawHints(s, pointer)).tailContiguousLength, 3, 'raw and known')
    t.is(track.counts.get(pointer), 0, 'no page reads without Hypercore')
    await s.close()
  }
})

test('getInfo reuses known tails without reading pages', async (t) => {
  const s = await create(t)
  t.teardown(async () => {
    await s.close()
  })

  const { core: positive, discoveryKey: positiveKey } = await seedSuffixCore(s, 51, {
    legacy: false
  })

  const zeroKey = b4a.alloc(32, 52)
  const zero = await s.createCore({ key: b4a.alloc(32, 52), discoveryKey: zeroKey })

  const beforePositive = await getHints(positive)
  const beforeZero = await getHints(zero)
  t.is(beforePositive.tailContiguousLength, 3, 'known positive')
  t.is(beforeZero.tailContiguousLength, 0, 'known zero')

  const track = trackPageReads(s, [positive.core.dataPointer, zero.core.dataPointer])
  try {
    const a = await s.getInfo(positiveKey)
    const b = await s.getInfo(zeroKey)
    t.is(a.hints.tailContiguousLength, 3)
    t.is(b.hints.tailContiguousLength, 0)
  } finally {
    track.restore()
  }

  t.is(track.counts.get(positive.core.dataPointer), 0, 'no pages for a known positive')
  t.is(track.counts.get(zero.core.dataPointer), 0, 'no pages for a known zero')
  t.alike(await getHints(positive), beforePositive)
  t.alike(await getHints(zero), beforeZero)

  await positive.close()
  await zero.close()
})

test('getInfo with hints disabled leaves unknown hints untouched', async (t) => {
  const s = await create(t)
  t.teardown(async () => {
    await s.close()
  })

  const { core, discoveryKey, pointer } = await seedSuffixCore(s, 53)

  const track = trackPageReads(s, [pointer])
  let info = null

  try {
    info = await s.getInfo(discoveryKey, { hints: false })
  } finally {
    track.restore()
  }

  t.is(info.hints, null, 'hints were not requested')
  t.is(track.counts.get(pointer), 0, 'no backfill scan')
  t.ok(b4a.equals(await rawHints(s, pointer), LEGACY_HINTS), 'raw hints untouched')

  await core.close()
})

test('getInfo with head disabled still computes the hidden tail', async (t) => {
  const s = await create(t)
  t.teardown(async () => {
    await s.close()
  })

  const { core, discoveryKey, pointer } = await seedSuffixCore(s, 54)

  const info = await s.getInfo(discoveryKey, { head: false })
  t.is(info.head, null, 'head was not requested')
  t.ok(info.auth !== null, 'auth is still read')
  t.is(info.hints.tailContiguousLength, 3, 'the hidden head computed the tail')
  t.is((await getHints(core)).tailContiguousLength, 3, 'the hidden head backfilled')

  await core.close()
})

test('getInfos preserves duplicates order and missing slots while backfilling', async (t) => {
  const s = await create(t)
  t.teardown(async () => {
    await s.close()
  })

  const { core: a, discoveryKey: aKey } = await seedSuffixCore(s, 55)

  const bKey = b4a.alloc(32, 56)
  const b = await s.createCore({ key: b4a.alloc(32, 56), discoveryKey: bKey })

  const missing = b4a.alloc(32, 99)
  const infos = await s.getInfos([aKey, missing, aKey, bKey])

  t.is(infos.length, 4)
  t.is(infos[1], null, 'missing cores stay null')
  t.ok(b4a.equals(infos[0].discoveryKey, aKey))
  t.ok(b4a.equals(infos[2].discoveryKey, aKey))
  t.ok(b4a.equals(infos[3].discoveryKey, bKey))
  t.is(infos[0].hints.tailContiguousLength, 3)
  t.is(infos[2].hints.tailContiguousLength, 3)
  t.is(infos[3].hints.tailContiguousLength, 0)
  t.alike(await s.getInfos([]), [])
  t.alike(await s.getInfos([missing]), [null])

  await a.close()
  await b.close()
})

test('a read-only lookup computes the tail without writing', async (t) => {
  const dir = await tmp(t)
  let discoveryKey = null
  let pointer = -1

  {
    const s = new Storage(dir)
    const seeded = await seedSuffixCore(s, 57)
    discoveryKey = seeded.discoveryKey
    pointer = seeded.pointer

    await seeded.core.close()
    await s.close()
  }

  {
    const s = new Storage(dir, { readOnly: true })
    const info = await s.getInfo(discoveryKey)
    t.alike(
      info.hints,
      {
        contiguousLength: 2,
        remoteContiguousLength: 3,
        recovering: 4,
        tailContiguousLength: 3
      },
      'reads compute for read-only storage'
    )
    await s.close()
  }

  {
    const s = new Storage(dir)
    t.ok(b4a.equals(await rawHints(s, pointer), LEGACY_HINTS), 'the read-only lookup wrote nothing')
    await s.close()
  }
})

test('a wrapped snapshot lookup does not overwrite a newer live tail', async (t) => {
  const s = await create(t)
  t.teardown(async () => {
    await s.close()
  })

  const { core, discoveryKey, pointer } = await seedSuffixCore(s, 66)
  const snapshot = s.db.snapshot()

  // a newer live same-head clear publishes tail 0 on the live db
  {
    const tx = core.write()
    tx.deleteBitfieldPage(0)
    await tx.flush()
  }

  const live = await rawHints(s, pointer)
  t.ok(b4a.equals(live, b4a.from('0f02030400', 'hex')), 'sanity check: the live clear won')

  const wrapped = new Storage(snapshot)
  let info = null

  try {
    info = await wrapped.getInfo(discoveryKey)
  } catch (err) {
    t.fail('the snapshot lookup rejected: ' + err.message)
  } finally {
    await wrapped.close()
  }

  if (info !== null) {
    t.is(info.hints.tailContiguousLength, 3, 'the snapshot lookup computes the historical tail')
  }

  t.ok(b4a.equals(await rawHints(s, pointer), live), 'the live hint survives the snapshot lookup')

  const fresh = await s.getInfo(discoveryKey)
  t.is(fresh.hints.tailContiguousLength, 0, 'a live lookup still computes the current tail')

  await core.close()
})

test('a wrapped read-only db computes the tail without writing', async (t) => {
  const dir = await tmp(t)
  let discoveryKey = null
  let pointer = -1

  {
    const s = new Storage(dir)
    const seeded = await seedSuffixCore(s, 65)
    discoveryKey = seeded.discoveryKey
    pointer = seeded.pointer

    await seeded.core.close()
    await s.close()
  }

  // the readOnly option only reaches the binding, so a wrapped db carries no flag
  const rocks = new RocksDB(path.join(dir, 'db'), { readOnly: true })
  const s = new Storage(rocks)

  try {
    let info = null
    try {
      info = await s.getInfo(discoveryKey)
    } catch (err) {
      t.fail('the wrapped read-only lookup rejected: ' + err.message)
    }

    if (info !== null) {
      t.alike(
        info.hints,
        {
          contiguousLength: 2,
          remoteContiguousLength: 3,
          recovering: 4,
          tailContiguousLength: 3
        },
        'computes for an opaque read-only db'
      )
    }

    // only the evidenced native read-only rejection is ignored, nothing else
    const write = s.db.write.bind(s.db)
    const batches = []
    let failure = new Error('disk full')

    s.db.write = (opts) => {
      const batch = write(opts)
      const err = failure
      batches.push(batch)
      batch.flush = () => Promise.reject(err)
      return batch
    }

    try {
      await t.exception(s.getInfo(discoveryKey), /disk full/)

      // the same batch message with another cause is not the native read-only one
      failure = new Error('Batch was not applied', {
        cause: Object.assign(new Error('disk full'), { code: 'EIO' })
      })

      await t.exception(s.getInfo(discoveryKey), /Batch was not applied/)
    } finally {
      s.db.write = write
      for (const batch of batches) batch.destroy()
    }
  } finally {
    await s.close()
  }

  {
    const s = new Storage(dir)
    t.ok(b4a.equals(await rawHints(s, pointer), LEGACY_HINTS), 'the lookups wrote nothing')
    await s.close()
  }
})

test('a same-batch clear and reseed keeps the fresh replacement tail', async (t) => {
  const s = await create(t)
  t.teardown(async () => {
    await s.close()
  })

  const { core, discoveryKey, pointer } = await seedSuffixCore(s, 67, { legacy: false })
  t.is((await getHints(core)).tailContiguousLength, 3, 'sanity check: the old tail')
  await core.close()

  const batches = s.db.stats.writeBatches

  // compose the clear, the replacement core and a recovering chunk in one shared view.
  // Each _exit hands the batch to the next entrant instead of flushing it.
  const view = await s._enter()
  const clear = new CorestoreTX(view)
  clear.clear()
  clear.apply()

  const keep = s._enter()
  const outer = s._exit()
  await keep

  const created = s.createCore({ key: b4a.alloc(32, 67), discoveryKey })
  const inner = s._exit()
  const sync = s._enter()
  await sync

  await s._flushRecovering(1234, view, [discoveryKey])

  const last = s._exit()
  await Promise.all([outer, inner, last, created])

  t.is(s.db.stats.writeBatches, batches + 1, 'one physical batch')

  const hints = hintsCodec.decode(await rawHints(s, pointer))
  t.is(hints.tailContiguousLength, 0, 'the fresh empty seed wins over the later hints rewrite')
  t.is(hints.recovering, 1234, 'the later hints rewrite still applied')

  const info = await s.getInfo(discoveryKey)
  t.is(info.hints.tailContiguousLength, 0, 'the raw hint needs no repair')
})

test('a same-batch clear without a seed leaves the tail absent', async (t) => {
  const s = await create(t)
  t.teardown(async () => {
    await s.close()
  })

  const { core, discoveryKey, pointer } = await seedSuffixCore(s, 68, { legacy: false })
  await core.close()

  const view = await s._enter()
  const clear = new CorestoreTX(view)
  clear.clear()
  clear.apply()

  await s._flushRecovering(4321, view, [discoveryKey])
  await s._exit()

  const hints = hintsCodec.decode(await rawHints(s, pointer))
  t.is(hints.tailContiguousLength, undefined, 'a cleared core cannot keep the old tail')
  t.is(hints.recovering, 4321, 'the hints rewrite still applied')
})

test('a store-head-only edit during lookup does not invalidate the backfill', async (t) => {
  const s = await create(t)
  t.teardown(async () => {
    await s.close()
  })

  const { core, discoveryKey, pointer } = await seedSuffixCore(s, 69)

  const { enteredPromise, release, restore } = pageGate(s, pointer)
  const lookup = s.getInfo(discoveryKey)

  try {
    if (!(await waitForScan(t, enteredPromise, lookup))) return
    await s.setSeed(b4a.alloc(32, 9))
  } finally {
    release()
    restore()
  }

  const info = await lookup
  t.is(info.hints.tailContiguousLength, 3, 'the lookup is consistent with its snapshot')
  t.is(
    hintsCodec.decode(await rawHints(s, pointer)).tailContiguousLength,
    3,
    'the live backfill was published'
  )

  await core.close()
})

test('a same-head mutation publishes a known tail before lookup', async (t) => {
  const s = await create(t)
  t.teardown(async () => {
    await s.close()
  })

  const { core, discoveryKey } = await seedSuffixCore(s, 58)

  {
    const tx = core.write()
    tx.setHead(tailHead(8))
    await tx.flush()
  }
  t.is((await getHints(core)).tailContiguousLength, 3, 'an unchanged head publishes')

  {
    const tx = core.write()
    tx.deleteBitfieldPage(0)
    await tx.flush()
  }
  t.is((await getHints(core)).tailContiguousLength, 0, 'a page mutation publishes')

  await core.close()
})

function pageGate(storage, pointer) {
  let entered
  const enteredPromise = new Promise((resolve) => {
    entered = resolve
  })
  let release
  const gate = new Promise((resolve) => {
    release = resolve
  })

  const restore = interceptSnapshotReads(storage, (key) => {
    if (!isBitfieldKey(key, pointer)) return null
    entered()
    return gate
  })

  return { enteredPromise, release, restore }
}

async function waitForScan(t, enteredPromise, lookup) {
  const scanned = await Promise.race([enteredPromise.then(() => true), lookup.then(() => false)])
  t.ok(scanned, 'the lookup scanned before the race')
  return scanned
}

test('a same-head clear during lookup wins over a stale backfill', async (t) => {
  const s = await create(t)
  t.teardown(async () => {
    await s.close()
  })

  const { core, discoveryKey, pointer } = await seedSuffixCore(s, 59)

  const { enteredPromise, release, restore } = pageGate(s, pointer)
  const lookup = s.getInfo(discoveryKey)

  try {
    if (!(await waitForScan(t, enteredPromise, lookup))) return

    const clear = core.write()
    clear.deleteBitfieldPage(0)
    await clear.flush()

    t.is((await getHints(core)).tailContiguousLength, 0, 'the clear publishes its tail')
  } finally {
    release()
    restore()
  }

  const info = await lookup
  t.is(info.hints.tailContiguousLength, 3, 'the lookup is consistent with its snapshot')
  t.alike(
    await getHints(core),
    { contiguousLength: 2, remoteContiguousLength: 3, recovering: 4, tailContiguousLength: 0 },
    'the winning clear tail survives'
  )

  await core.close()
})

test('a hints-only edit during lookup keeps its fields and gains the tail', async (t) => {
  const s = await create(t)
  t.teardown(async () => {
    await s.close()
  })

  const { core, discoveryKey, pointer } = await seedSuffixCore(s, 60)

  const { enteredPromise, release, restore } = pageGate(s, pointer)
  const lookup = s.getInfo(discoveryKey)

  try {
    if (!(await waitForScan(t, enteredPromise, lookup))) return

    const edit = core.write()
    edit.setHints({ contiguousLength: 6, remoteContiguousLength: 1, recovering: 0 })
    await edit.flush()

    t.is(
      hintsCodec.decode(await rawHints(s, pointer)).tailContiguousLength,
      undefined,
      'the edit keeps the tail unknown'
    )
  } finally {
    release()
    restore()
  }

  const info = await lookup
  t.is(info.hints.tailContiguousLength, 3, 'the lookup keeps its snapshot fields')
  t.alike(
    await getHints(core),
    { contiguousLength: 6, remoteContiguousLength: 1, recovering: 0, tailContiguousLength: 3 },
    'the current fields survive and gain the tail'
  )

  await core.close()
})

test('a delete and recreate during lookup is never overwritten', async (t) => {
  const s = await create(t)
  t.teardown(async () => {
    await s.close()
  })

  const { core, discoveryKey } = await seedSuffixCore(s, 61)
  const ptr = core.core
  await core.close()

  const { enteredPromise, release, restore } = pageGate(s, ptr.dataPointer)
  const lookup = s.getInfo(discoveryKey)

  try {
    if (!(await waitForScan(t, enteredPromise, lookup))) return

    await s.deleteCore(ptr)

    const replacement = await s.createCore({
      key: b4a.alloc(32, 62),
      discoveryKey,
      core: { corePointer: ptr.corePointer, dataPointer: ptr.dataPointer }
    })

    const head = replacement.write()
    head.setHead(tailHead(8))
    await head.flush()

    await putRawHints(s, ptr.dataPointer, LEGACY_HINTS)
    t.is(
      hintsCodec.decode(await rawHints(s, ptr.dataPointer)).tailContiguousLength,
      undefined,
      'the replacement starts unknown'
    )
  } finally {
    release()
    restore()
  }

  const info = await lookup
  t.is(info.hints.tailContiguousLength, 3, 'the lookup is consistent with its snapshot')
  t.ok(
    b4a.equals(await rawHints(s, ptr.dataPointer), LEGACY_HINTS),
    'the replacement is not overwritten'
  )

  const fresh = await s.getInfo(discoveryKey)
  t.is(fresh.hints.tailContiguousLength, 0, 'a fresh lookup derives the replacement tail')
  t.is(
    hintsCodec.decode(await rawHints(s, ptr.dataPointer)).tailContiguousLength,
    0,
    'the replacement gets its own backfill'
  )
})

test('a failed lifecycle after the snapshot does not invalidate a backfill', async (t) => {
  const s = await create(t)
  t.teardown(async () => {
    await s.close()
  })

  const View = require('../lib/view.js')
  const { core, discoveryKey, pointer } = await seedSuffixCore(s, 63)

  const { enteredPromise, release, restore } = pageGate(s, pointer)
  const lookup = s.getInfo(discoveryKey)

  try {
    if (!(await waitForScan(t, enteredPromise, lookup))) return

    let entered
    const enteredPromise2 = new Promise((resolve) => {
      entered = resolve
    })
    let fail
    const lifecycle = new Promise((resolve, reject) => {
      fail = reject
    })

    const pending = View.exclusive(s.db, async () => {
      entered()
      await lifecycle
    })
    pending.catch(() => {})

    await enteredPromise2
    fail(new Error('nope'))
    await t.exception(pending, /nope/)
  } finally {
    release()
    restore()
  }

  const info = await lookup
  t.is(info.hints.tailContiguousLength, 3, 'the failed lifecycle did not invalidate')
  t.is(
    hintsCodec.decode(await rawHints(s, pointer)).tailContiguousLength,
    3,
    'the live backfill was published'
  )

  await core.close()
})

test('a mixed getInfos argument error leaves no unhandled rejections', async (t) => {
  // Bare has no process-level unhandled rejection hook, so this is Node-only
  if (typeof process === 'undefined' || typeof process.on !== 'function') {
    t.pass('node-only unhandled rejection check')
    return
  }

  const s = await create(t)
  t.teardown(async () => {
    await s.close()
  })

  const discoveryKey = b4a.alloc(32, 64)
  await s.createCore({ key: b4a.alloc(32, 64), discoveryKey })

  const rejections = []
  const onRejection = (err) => rejections.push(err)
  process.on('unhandledRejection', onRejection)

  try {
    await t.exception.all(s.getInfos([discoveryKey, null]))
    await new Promise((resolve) => setTimeout(resolve, 20))
    t.alike(
      rejections.map((err) => err && err.message),
      [],
      'no later unhandled read rejections'
    )

    const info = await s.getInfo(discoveryKey)
    t.is(info.hints.tailContiguousLength, 0, 'a later lookup still works')
  } finally {
    process.removeListener('unhandledRejection', onRejection)
  }
})

test('a no-wait lifecycle section defers its callback', async (t) => {
  const s = await create(t)
  t.teardown(async () => {
    await s.close()
  })

  const View = require('../lib/view.js')
  const order = []

  Promise.resolve().then(() => order.push('queued'))

  const section = View.exclusive(s.db, () => {
    order.push('callback')
  })

  await section

  t.alike(order, ['queued', 'callback'], 'the callback stays deferred like upstream')
})

test('a published named tail is maintained through the same data pointer', async (t) => {
  const s = await create(t)
  t.teardown(async () => {
    await s.close()
  })

  const parent = await s.createCore({ key: b4a.alloc(32, 70), discoveryKey: b4a.alloc(32, 70) })
  const named = await parent.createSession('named', null)
  const pointer = named.core.dataPointer

  {
    const tx = named.write()
    tx.putBitfieldPage(0, tailPage(new Set([5, 6, 7])))
    tx.setHead(tailHead(8))
    await tx.flush()
  }

  t.is(await rawHints(s, pointer), null, 'a named pointer has no hints record')

  const discoveryKey = b4a.alloc(32, 71)
  const shared = await s.createCore({
    key: b4a.alloc(32, 71),
    discoveryKey,
    core: { corePointer: 70, dataPointer: pointer }
  })

  t.is(
    (await s.getInfo(discoveryKey)).hints.tailContiguousLength,
    3,
    'the first shared lookup publishes the named pages'
  )
  t.is(rawTail(await rawHints(s, pointer)), 3, 'the named data now has a published tail')

  t.is(rawTail(await rawHints(s, parent.core.dataPointer)), 0, 'the parent keeps its own zero')
  t.is(
    (await s.getInfo(b4a.alloc(32, 70))).hints.tailContiguousLength,
    0,
    'the parent default stays isolated'
  )

  {
    const tx = named.write()
    tx.deleteBitfieldPage(0)
    await tx.flush()
  }
  t.is(rawTail(await rawHints(s, pointer)), 0, 'the named clear corrects the raw tail first')
  t.is(
    (await s.getInfo(discoveryKey)).hints.tailContiguousLength,
    0,
    'a metadata lookup agrees with the clear'
  )

  {
    const tx = named.write()
    tx.putBitfieldPage(0, tailPage(new Set([0])))
    tx.setHead(tailHead(1))
    await tx.flush()
  }
  t.is(rawTail(await rawHints(s, pointer)), 1, 'growth from a known zero')

  {
    const tx = named.write()
    tx.setHead(tailHead(3))
    await tx.flush()
  }
  t.is(rawTail(await rawHints(s, pointer)), 0, 'a named head edit corrects the tail')

  {
    const tx = named.write()
    tx.setHints({
      contiguousLength: 6,
      remoteContiguousLength: 1,
      recovering: 0,
      tailContiguousLength: 98
    })
    await tx.flush()
  }
  t.alike(
    hintsCodec.decode(await rawHints(s, pointer)),
    { contiguousLength: 6, remoteContiguousLength: 1, recovering: 0, tailContiguousLength: 0 },
    'a named hints edit keeps its fields but cannot forge the tail'
  )

  const resumed = await parent.resumeSession('named')
  {
    const tx = resumed.write()
    tx.putBitfieldPage(0, tailPage(new Set([0, 1])))
    tx.setHead(tailHead(2))
    await tx.flush()
  }
  t.is(rawTail(await rawHints(s, pointer)), 2, 'a resumed named handle maintains the tail')

  await resumed.close()
  await shared.close()
  await named.close()

  const recreated = await parent.createSession('named', null)
  t.is(rawTail(await rawHints(s, pointer)), 0, 'a recreated named session clears the tail')
  await recreated.close()

  await parent.close()
})

test('a same-head named clear does not let a paused fill publish a stale tail', async (t) => {
  const s = await create(t)
  t.teardown(async () => {
    await s.close()
  })

  const parent = await s.createCore({ key: b4a.alloc(32, 72), discoveryKey: b4a.alloc(32, 72) })
  const named = await parent.createSession('named', null)
  const pointer = named.core.dataPointer

  {
    const tx = named.write()
    tx.putBitfieldPage(0, tailPage(new Set([5, 6, 7])))
    tx.setHead(tailHead(8))
    await tx.flush()
  }

  const discoveryKey = b4a.alloc(32, 73)
  const shared = await s.createCore({
    key: b4a.alloc(32, 73),
    discoveryKey,
    core: { corePointer: 72, dataPointer: pointer }
  })

  t.is(await rawHints(s, pointer), null, 'the tail is still unknown')

  const { enteredPromise, release, restore } = pageGate(s, pointer)
  const lookup = s.getInfo(discoveryKey)

  try {
    if (!(await waitForScan(t, enteredPromise, lookup))) return

    const clear = named.write()
    clear.deleteBitfieldPage(0)
    await clear.flush()

    t.is(await rawHints(s, pointer), null, 'the unknown named clear publishes nothing')
  } finally {
    release()
    restore()
  }

  const info = await lookup
  t.is(info.hints.tailContiguousLength, 3, 'the lookup keeps its snapshot answer')
  t.is(await rawHints(s, pointer), null, 'the stale snapshot value is not installed')

  const fresh = await s.getInfo(discoveryKey)
  t.is(fresh.hints.tailContiguousLength, 0, 'the next lookup reads the cleared pages')
  t.is(rawTail(await rawHints(s, pointer)), 0, 'and persists the real tail')

  await shared.close()
  await named.close()
  await parent.close()
})

test('an unknown named head edit does not discard an unrelated paused fill', async (t) => {
  const s = await create(t)
  t.teardown(async () => {
    await s.close()
  })

  const { core, discoveryKey, pointer } = await seedSuffixCore(s, 74)
  const parent = await s.createCore({ key: b4a.alloc(32, 75), discoveryKey: b4a.alloc(32, 75) })
  const named = await parent.createSession('head-only', tailHead(8))
  const namedPointer = named.core.dataPointer

  t.is(await rawHints(s, namedPointer), null, 'the named pointer has no hints record')

  const { enteredPromise, release, restore } = pageGate(s, pointer)
  const lookup = s.getInfo(discoveryKey)

  try {
    if (!(await waitForScan(t, enteredPromise, lookup))) return

    const tx = named.write()
    tx.setHead(tailHead(9))
    await tx.flush()

    t.is(await rawHints(s, namedPointer), null, 'the named head edit writes no hints')
  } finally {
    release()
    restore()
  }

  const info = await lookup
  t.is(info.hints.tailContiguousLength, 3, 'the lookup still derives the tail')
  t.is(
    hintsCodec.decode(await rawHints(s, pointer)).tailContiguousLength,
    3,
    'the unrelated fill publishes its tail'
  )

  await named.close()
  await parent.close()
  await core.close()
})
