const test = require('brittle')
const b4a = require('b4a')
const {
  createCore,
  createSeedCore,
  writeBlocks,
  create,
  readBlocks,
  readTreeNodes,
  getAuth,
  getGroup,
  getHead,
  getDependency,
  getHints,
  getUserData,
  getBitfieldPages,
  tailPage,
  tailHead,
  putTail,
  interceptBatchFlush
} = require('./helpers')

test('basic atomized flow with a single core', async (t) => {
  const core = await createCore(t)
  await writeBlocks(core, 2)

  const initBlocks = [b4a.from('block0'), b4a.from('block1')]
  t.alike(await readBlocks(core, 3), [...initBlocks, null], 'sanity check')

  const atom = core.createAtom()
  const atomCore = core.atomize(atom)

  await writeBlocks(atomCore, 1, { start: 2 })
  const expected = [...initBlocks, b4a.from('block2'), null]

  t.alike(await readBlocks(core, 4), [...initBlocks, null, null], 'not added to original core')
  t.alike(await readBlocks(atomCore, 4), expected, 'added to atomized core')

  await atom.flush()

  t.alike(await readBlocks(core, 4), expected, 'flushing adds to the original core')
  t.alike(await readBlocks(atomCore, 4), expected, 'added to atomized core')
})

test('write to original core while there is an atomized one', async (t) => {
  const core = await createCore(t)
  await writeBlocks(core, 2)
  const initBlocks = [b4a.from('block0'), b4a.from('block1')]

  const atom = core.createAtom()
  const atomCore = core.atomize(atom)

  await writeBlocks(core, 1, { start: 2 })
  const expected = [...initBlocks, b4a.from('block2'), null]

  t.alike(await readBlocks(core, 4), expected, 'added to original core')
  t.alike(await readBlocks(atomCore, 4), expected, 'added to atomized core')

  await atom.flush()

  t.alike(await readBlocks(core, 4), expected, 'flushed core')
  t.alike(await readBlocks(atomCore, 4), expected, 'flushed atom core')
})

test('first writes to a core are from an atom', async (t) => {
  const core = await createCore(t)

  const atom = core.createAtom()
  const atomCore = core.atomize(atom)

  await writeBlocks(atomCore, 1)

  const expected = [b4a.from('block0'), null]
  t.alike(await readBlocks(atomCore, 2), expected, 'added to atom core')
  t.alike(await readBlocks(core, 2), [null, null], 'not yet added to original')

  await atom.flush()

  t.alike(await readBlocks(core, 2), expected, 'added to original after flush')
})

test('atomized flow with write/delete operations on a single core', async (t) => {
  const core = await createCore(t)
  await writeBlocks(core, 3)

  const initBlocks = [0, 1, 2].map((i) => b4a.from(`block${i}`))
  t.alike(await readBlocks(core, 4), [...initBlocks, null], 'sanity check')

  const atom = core.createAtom()
  const atomCore = core.atomize(atom)

  {
    const tx = atomCore.write()
    tx.deleteBlock(1)
    tx.deleteBlock(4) // doesn't exist yet
    await tx.flush()
  }
  await writeBlocks(atomCore, 3, { start: 3 })

  const expected = [
    b4a.from('block0'),
    null,
    b4a.from('block2'),
    b4a.from('block3'),
    b4a.from('block4'),
    b4a.from('block5'),
    null
  ]
  t.alike(await readBlocks(atomCore, 7), expected)
  t.alike(
    await readBlocks(core, 7),
    [...initBlocks, null, null, null, null],
    'original not yet updated'
  )

  await atom.flush()
  t.alike(await readBlocks(core, 7), expected)
})

test('atomized flow with all non-delete operations on a single core', async (t) => {
  const core = await createCore(t)
  await writeBlocks(core, 2)

  const atom = core.createAtom()
  const atomCore = core.atomize(atom)

  {
    await writeBlocks(atomCore, 2, { start: 2 })

    const tx = atomCore.write()
    tx.putTreeNode({
      index: 0,
      size: 1,
      hash: b4a.from('a'.repeat(64), 'hex')
    })
    tx.setAuth({
      key: b4a.alloc(32),
      discoveryKey: b4a.alloc(32),
      manifest: null,
      keyPair: null,
      encryptionKey: b4a.from('a'.repeat(64, 'hex'))
    })
    tx.setHead({
      fork: 1,
      length: 3,
      rootHash: b4a.from('a'.repeat(64), 'hex'),
      signature: b4a.from('b'.repeat(64), 'hex')
    })
    tx.setDependency({
      dataPointer: 1,
      length: 3
    })
    tx.setHints({
      contiguousLength: 1
    })
    tx.setGroup({
      key: b4a.alloc(32, 2),
      pointer: 5
    })
    tx.putUserData('key', b4a.from('value'))
    tx.putBitfieldPage(0, b4a.from('bitfield-data-1'))

    await tx.flush()
  }

  const expBlocks = [
    b4a.from('block0'),
    b4a.from('block1'),
    b4a.from('block2'),
    b4a.from('block3'),
    null
  ]
  const expNodes = [
    {
      index: 0,
      size: 1,
      hash: b4a.from('a'.repeat(64), 'hex')
    },
    null
  ]
  const expAuth = {
    key: b4a.alloc(32),
    discoveryKey: b4a.alloc(32),
    manifest: null,
    keyPair: null,
    encryptionKey: b4a.from('a'.repeat(64, 'hex'))
  }
  const expHead = {
    fork: 1,
    length: 3,
    rootHash: b4a.from('a'.repeat(64), 'hex'),
    signature: b4a.from('b'.repeat(64), 'hex'),
    timestamp: 0
  }
  const expDependency = {
    dataPointer: 1,
    length: 3
  }
  const expHints = {
    contiguousLength: 1,
    remoteContiguousLength: 0,
    recovering: 0
  }
  const expPublishedHints = { ...expHints, tailContiguousLength: 0 }
  const expBitfields = [b4a.from('bitfield-data-1'), null]
  const expGroup = {
    key: b4a.alloc(32, 2),
    pointer: 5
  }

  t.alike(await readBlocks(atomCore, 5), expBlocks, 'blocks atom')
  t.alike(
    await readBlocks(core, 5),
    [b4a.from('block0'), b4a.from('block1'), null, null, null],
    'blocks orig pre flush'
  )

  t.alike(await readTreeNodes(atomCore, 2), expNodes, 'tree nodes atom')
  t.alike(await readTreeNodes(core, 2), [null, null], 'tree nodes orig pre flush')

  t.alike(await getAuth(atomCore), expAuth, 'auth atom')
  t.alike(
    await getAuth(core),
    {
      key: b4a.alloc(32),
      discoveryKey: b4a.alloc(32),
      manifest: null,
      keyPair: null,
      encryptionKey: null
    },
    'auth orig pre flush'
  )

  t.alike(await getHead(atomCore), expHead, 'head atom')
  t.alike(await getHead(core), null, 'head orig pre flush')

  t.alike(await getDependency(atomCore), expDependency, 'dependency atom')
  t.alike(await getDependency(core), null, 'dependency orig pre flush')

  t.alike(await getHints(atomCore), expHints, 'hints atom')
  t.alike(
    await getHints(core),
    { contiguousLength: 0, remoteContiguousLength: 0, recovering: 0, tailContiguousLength: 0 },
    'seeded hints orig pre flush'
  )

  t.alike(await getUserData(atomCore, 'key'), b4a.from('value'), 'userdata atom')
  t.alike(await getUserData(core, 'key'), null, 'userdata orig pre flush')

  t.alike(await getBitfieldPages(atomCore, 2), expBitfields, 'bitfields atom')
  t.alike(await getBitfieldPages(core, 2), [null, null], 'bitfields orig pre flush')

  t.alike(await getGroup(atomCore), expGroup, 'group atom')
  t.alike(await getGroup(core), null, 'group orig pre flush')

  await atom.flush()
  t.alike(await readBlocks(core, 5), expBlocks, 'blocks orig post flush')
  t.alike(await readTreeNodes(core, 2), expNodes, 'tree nodes orig post flush')
  t.alike(await getAuth(core, 2), expAuth, 'auth orig post flush')
  t.alike(await getHead(core), expHead, 'head orig post flush')
  t.alike(await getDependency(core), expDependency, 'dependency orig post flush')
  t.alike(await getHints(core), expPublishedHints, 'hints orig post flush')
  t.alike(await getUserData(core, 'key'), b4a.from('value'), 'userdata orig post flush')
  t.alike(await getBitfieldPages(core, 2), expBitfields, 'bitfields orig post flush')
  t.alike(await getGroup(core), expGroup, 'group orig post flush')
})

test('basic atomized flow with multiple cores', async (t) => {
  const storage = await create(t)
  t.teardown(async () => {
    await storage.close()
  }, 100000)

  const key0 = b4a.from('0'.repeat(64), 'hex')
  const key1 = b4a.from('1'.repeat(64), 'hex')
  const key2 = b4a.from('2'.repeat(64), 'hex')

  const cores = await Promise.all([
    storage.createCore({ key: key0, discoveryKey: key0 }),
    storage.createCore({ key: key1, discoveryKey: key1 }),
    storage.createCore({ key: key2, discoveryKey: key2 })
  ])
  const [core0, core1, core2] = cores
  t.teardown(async () => {
    await Promise.all(cores.map((c) => c.close()))
  }, 1)

  await Promise.all([
    writeBlocks(core0, 2, { pre: 'c0-' }),
    writeBlocks(core1, 2, { pre: 'c1-' }),
    writeBlocks(core2, 2, { pre: 'c2-' })
  ])

  const initBlocks = [
    [b4a.from('c0-block0'), b4a.from('c0-block1'), null],
    [b4a.from('c1-block0'), b4a.from('c1-block1'), null],
    [b4a.from('c2-block0'), b4a.from('c2-block1'), null]
  ]

  const readAllBlocks = async (cores, length) => {
    return await Promise.all([
      readBlocks(cores[0], length),
      readBlocks(cores[1], length),
      readBlocks(cores[2], length)
    ])
  }
  t.alike(await readAllBlocks(cores, 3), initBlocks, 'sanity check')

  const atomStorage = storage.createAtom()
  const atomCores = [
    core0.atomize(atomStorage),
    core1.atomize(atomStorage),
    core2.atomize(atomStorage)
  ]

  await Promise.all([
    writeBlocks(atomCores[0], 2, { start: 2, pre: 'c0-' }),
    writeBlocks(atomCores[1], 2, { start: 2, pre: 'c1-' }),
    writeBlocks(atomCores[2], 2, { start: 2, pre: 'c2-' })
  ])

  const expBlocks = [
    [
      b4a.from('c0-block0'),
      b4a.from('c0-block1'),
      b4a.from('c0-block2'),
      b4a.from('c0-block3'),
      null
    ],
    [
      b4a.from('c1-block0'),
      b4a.from('c1-block1'),
      b4a.from('c1-block2'),
      b4a.from('c1-block3'),
      null
    ],
    [
      b4a.from('c2-block0'),
      b4a.from('c2-block1'),
      b4a.from('c2-block2'),
      b4a.from('c2-block3'),
      null
    ]
  ]

  t.alike(await readAllBlocks(atomCores, 5), expBlocks, 'atom pre flush')
  t.alike(await readAllBlocks(cores, 3), initBlocks, 'cores pre flush')

  await atomStorage.flush()
  t.alike(await readAllBlocks(cores, 5), expBlocks, 'cores post flush')
})

test('conflicting writes to original core before an atomized write--atomized wins', async (t) => {
  const core = await createCore(t)
  await writeBlocks(core, 2)
  const initBlocks = [b4a.from('block0'), b4a.from('block1')]

  const atom = core.createAtom()
  const atomCore = core.atomize(atom)

  await writeBlocks(core, 2, { pre: 'orig-', start: 2 })
  await writeBlocks(atomCore, 1, { pre: 'atom-', start: 2 })

  const expected = [...initBlocks, b4a.from('atom-block2'), b4a.from('orig-block3'), null]

  t.alike(
    await readBlocks(core, 5),
    [...initBlocks, b4a.from('orig-block2'), b4a.from('orig-block3'), null],
    'no atom blocks in original core pre flush'
  )
  t.alike(await readBlocks(atomCore, 5), expected, 'atomized core overrode the orig core change')

  await atom.flush()

  t.alike(await readBlocks(core, 5), expected, 'core equal to atom one after flush')
})

test('conflicting writes to original core after an atomized write--atomized wins', async (t) => {
  const core = await createCore(t)
  await writeBlocks(core, 2)
  const initBlocks = [b4a.from('block0'), b4a.from('block1')]

  const atom = core.createAtom()
  const atomCore = core.atomize(atom)

  await writeBlocks(atomCore, 1, { pre: 'atom-', start: 2 })
  await writeBlocks(core, 2, { pre: 'orig-', start: 2 })

  const expected = [...initBlocks, b4a.from('atom-block2'), b4a.from('orig-block3'), null]

  t.alike(
    await readBlocks(core, 5),
    [...initBlocks, b4a.from('orig-block2'), b4a.from('orig-block3'), null],
    'no atom blocks in original core pre flush'
  )
  t.alike(await readBlocks(atomCore, 5), expected, 'atomized core overrode the orig core change')

  await atom.flush()

  t.alike(await readBlocks(core, 5), expected, 'core equal to atom one after flush')
})

test('atomized tail keeps pending hints sealed and commits in one batch', async (t) => {
  const core = await createCore(t)
  await putTail(core, [5, 6, 7], 8)
  const hints = Object.create({
    get contiguousLength() {
      return 8
    }
  })
  hints.remoteContiguousLength = 4
  hints.recovering = 0
  hints.tailContiguousLength = 99
  const atom = core.createAtom()
  const atomCore = core.atomize(atom)
  const tx = atomCore.write()
  tx.putBitfieldPage(0, tailPage([4, 5, 6, 7]))
  tx.setHints(hints)
  t.is(await tx.flush(), false, 'staged synchronously')
  t.is(hints.tailContiguousLength, 99, 'the caller hints object is not altered')
  const pending = { contiguousLength: 8, remoteContiguousLength: 4, recovering: 0 }
  t.alike(await getHints(atomCore), pending, 'pending hints keep getter fields and omit the tail')
  const pendingSnapshot = atomCore.snapshot()
  try {
    t.alike(await getHints(pendingSnapshot), pending, 'pending snapshot omits the supplied tail')
  } finally {
    await pendingSnapshot.close()
  }
  t.is((await getHints(core)).tailContiguousLength, 3, 'raw default untouched while pending')
  let snapshot = null
  atom.onflush(() => {
    snapshot = atomCore.snapshot()
  })
  const before = core.db.stats.writeBatches
  await atom.flush()
  t.is(core.db.stats.writeBatches - before, 1, 'one physical batch')
  const committed = { ...pending, tailContiguousLength: 4 }
  t.alike(await getHints(core), committed, 'committed hints derive the staged page')
  t.ok(snapshot !== null, 'the onflush hook ran')
  try {
    t.alike(await getHints(snapshot), committed, 'the hook snapshot sees committed hints')
    const snapshotPage = await getBitfieldPages(snapshot, 1)
    t.alike(snapshotPage, [tailPage([4, 5, 6, 7])], 'the hook snapshot sees committed page')
  } finally {
    await snapshot.close()
  }
})

test('atom flush seals staged pages and rolls back failures', async (t) => {
  const s = await create(t)
  t.teardown(() => s.close())
  const a = await createSeedCore(s, 60)
  const atom = a.createAtom()
  const atomA = a.atomize(atom)
  await putTail(atomA, [0, 1], 2)
  let mutated = false
  const restore = interceptBatchFlush(s.db, async (batch, flush) => {
    try {
      const [page] = await getBitfieldPages(atomA, 1)
      page[0] = 0
      mutated = true
    } catch (err) {
      batch.destroy()
      throw err
    }
    return flush()
  })
  try {
    await atom.flush()
  } finally {
    restore()
  }
  t.ok(mutated, 'staged page mutated before physical write')
  const [stored] = await getBitfieldPages(a, 1)
  t.ok(b4a.equals(stored, tailPage([0, 1])), 'persisted page keeps derived bytes')
  t.is((await getHints(a)).tailContiguousLength, 2, 'raw tail matches persisted page')
  const state = async () => [await getHead(a), await getBitfieldPages(a, 1), await getHints(a)]
  const committed = await state()
  const failAtom = a.createAtom()
  const atomCore = a.atomize(failAtom)
  await putTail(atomCore, [0], 1)
  const restoreFailed = interceptBatchFlush(s.db, (batch) => {
    batch.destroy()
    return Promise.reject(new Error('injected batch failure'))
  })
  try {
    await t.exception(failAtom.flush(), /injected batch failure/)
  } finally {
    restoreFailed()
  }
  t.alike(await state(), committed, 'failed flush left no partial commit')
  await putTail(atomCore, [0], 1)
  await failAtom.flush()
  t.is((await getHead(a)).length, 1, 'retry commits head')
  t.ok(b4a.equals((await getBitfieldPages(a, 1))[0], tailPage([0])), 'retry commits page')
  t.is((await getHints(a)).tailContiguousLength, 1, 'retry commits tail')
})

test('atom, mixed and block-only writes keep submission order', async (t) => {
  const s = await create(t)
  t.teardown(() => s.close())
  const a = await createSeedCore(s, 36)
  const b = await createSeedCore(s, 37)
  const atom = s.createAtom()
  const atomA = a.atomize(atom)
  const atomB = b.atomize(atom)
  await putTail(atomA, [0], 1)
  await putTail(atomB, [0], 1)
  const atomic = atom.flush()
  const tx = b.write()
  tx.putBitfieldPage(0, tailPage([0, 1]))
  tx.setHead(tailHead(2))
  await Promise.all([atomic, tx.flush()])
  const hintsB = await getHints(b)
  t.alike([(await getHead(b)).length, hintsB.tailContiguousLength], [2, 2], 'ordinary write wins')
  t.ok(b4a.equals((await getBitfieldPages(b, 1))[0], tailPage([0, 1])), 'later page wins')
  const hintsA = await getHints(a)
  t.alike([(await getHead(a)).length, hintsA.tailContiguousLength], [1, 1], 'atom commits its core')
  const core = await createSeedCore(s, 38)
  const mixed = core.write()
  mixed.putBlock(0, b4a.from('mixed'))
  mixed.putBitfieldPage(0, tailPage([0]))
  mixed.setHead(tailHead(1))
  const first = mixed.flush()
  const later = core.write()
  later.putBlock(0, b4a.from('later'))
  const second = later.flush()
  await Promise.all([first, second])
  t.alike(await readBlocks(core, 1), [b4a.from('later')], 'later block write wins')
  t.is((await getHead(core)).length, 1, 'mixed batch wrote its head')
  t.is((await getHints(core)).tailContiguousLength, 1, 'mixed batch derived its tail')
})

test('atom tail includes an ordinary clear on a page it did not touch', async (t) => {
  const core = await createCore(t)
  const length = 32768 + 8
  const init = core.write()
  init.putBitfieldPage(0, b4a.alloc(4096, 0xff))
  init.putBitfieldPage(1, tailPage([0, 1, 2, 3, 4, 5, 6, 7]))
  init.setHead(tailHead(length))
  await init.flush()
  const atom = core.createAtom()
  const atomCore = core.atomize(atom)
  const atomTx = atomCore.write()
  atomTx.putBitfieldPage(1, tailPage([0, 1, 2, 3, 4, 5, 6, 7]))
  await atomTx.flush()
  const clear = core.write()
  clear.deleteBitfieldPageRange(0, 1)
  await clear.flush()
  t.is((await getHints(core)).tailContiguousLength, 8, 'ordinary clear persisted')
  await atom.flush()
  t.is((await getHints(core)).tailContiguousLength, 8, 'tail reflects both pages')
})

test('named writes stay private and atomized deleteSessions is staged', async (t) => {
  const core = await createCore(t)
  await putTail(core, [5, 6, 7], 8)
  const before = await getHints(core)
  const named = await core.createSession('named', null)
  const tx = named.write()
  tx.putBitfieldPage(0, tailPage([0, 1, 2, 3, 4, 5, 6, 7]))
  tx.setHead(tailHead(8))
  tx.setHints({ contiguousLength: 8 })
  await tx.flush()
  t.alike(await getHints(core), before, 'default hints unchanged')
  t.is((await getHints(named)).contiguousLength, 8, 'named writes use named pointer')
  const atom = core.createAtom()
  const atomCore = core.atomize(atom)
  await atomCore.deleteSessions()
  const committed = await readSessions(core)
  t.alike(committed, [{ name: 'named', dataPointer: named.core.dataPointer }], 'keeps sessions')
  t.alike(await readSessions(atomCore), [], 'atom sees staged clear')
  await atom.flush()
  t.alike(await readSessions(core), [], 'commit clears sessions')
})

async function readSessions(storage) {
  const rx = storage.read()
  const promise = rx.getSessions()
  rx.tryFlush()
  return await promise
}
