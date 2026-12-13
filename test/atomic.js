const test = require('brittle')
const b4a = require('b4a')
const {
  createCore,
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
  tailHead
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

test('atomized default tail commits in one physical batch', async (t) => {
  const s = await create(t)
  t.teardown(async () => {
    await s.close()
  })

  const core = await s.createCore({ key: b4a.alloc(32, 31), discoveryKey: b4a.alloc(32, 31) })
  {
    const tx = core.write()
    tx.putBitfieldPage(0, tailPage(new Set([5, 6, 7])))
    tx.setHead(tailHead(8))
    await tx.flush()
  }
  t.is((await getHints(core)).tailContiguousLength, 3, 'sanity check')

  const atom = core.createAtom()
  const atomCore = core.atomize(atom)

  const tx = atomCore.write()
  tx.putBitfieldPage(0, tailPage(new Set([4, 5, 6, 7])))
  tx.setHints({ contiguousLength: 8, tailContiguousLength: 99 })
  t.is(await tx.flush(), false, 'staged synchronously')
  t.is((await getHints(atomCore)).contiguousLength, 8, 'read your writes')
  t.is((await getHints(core)).tailContiguousLength, 3, 'raw default untouched while pending')

  const write = s.db.write.bind(s.db)
  let batches = 0
  s.db.write = (opts) => {
    batches++
    return write(opts)
  }

  try {
    await atom.flush()
  } finally {
    s.db.write = write
  }

  t.is(batches, 1, 'one physical batch, no repair flush')
  const hints = await getHints(core)
  t.is(hints.tailContiguousLength, 4, 'derived against the committed base at physical flush')
  t.is(hints.contiguousLength, 8, 'staged hints kept')

  await core.close()
})

test('failed physical flush leaves the raw default untouched', async (t) => {
  const s = await create(t)
  t.teardown(async () => {
    await s.close()
  })

  const a = await s.createCore({ key: b4a.alloc(32, 32), discoveryKey: b4a.alloc(32, 32) })
  const b = await s.createCore({ key: b4a.alloc(32, 33), discoveryKey: b4a.alloc(32, 33) })

  {
    const tx = b.write()
    tx.putBitfieldPage(0, tailPage(new Set([0, 1])))
    tx.setHead(tailHead(2))
    await tx.flush()
  }

  const committedA = {
    head: await getHead(a),
    pages: await getBitfieldPages(a, 1),
    hints: await getHints(a)
  }
  const committedB = await getHints(b)
  t.is(committedA.head, null, 'sanity check: uncommitted head')
  t.is(committedA.hints.tailContiguousLength, 0, 'sanity check: seeded tail')

  const atom = a.createAtom()
  const atomCore = a.atomize(atom)
  {
    const tx = atomCore.write()
    tx.putBitfieldPage(0, tailPage(new Set([0])))
    tx.setHead(tailHead(1))
    await tx.flush()
  }

  // fail the physical batch the finalizer returns, after the tail was derived into it
  const write = s.db.write.bind(s.db)
  let injected = false
  s.db.write = (opts) => {
    const batch = write(opts)
    if (injected) return batch
    injected = true
    batch.flush = () => {
      delete batch.flush // the batch is pooled, do not leak the stub into the next write
      batch.destroy()
      return Promise.reject(new Error('injected batch failure'))
    }
    return batch
  }

  try {
    await t.exception(atom.flush(), /injected batch failure/)
  } finally {
    s.db.write = write
  }
  t.ok(injected, 'the physical batch flush was reached')

  t.alike(await getHead(a), committedA.head, 'committed head unchanged')
  t.alike(await getBitfieldPages(a, 1), committedA.pages, 'committed pages unchanged')
  t.alike(await getHints(a), committedA.hints, 'raw hints unchanged')
  t.alike(await getHints(b), committedB, 'unrelated default untouched')

  {
    const tx = atomCore.write()
    tx.putBitfieldPage(0, tailPage(new Set([0])))
    tx.setHead(tailHead(1))
    await tx.flush()
  }
  await atom.flush()

  t.is((await getHead(a)).length, 1, 'a later successful flush commits')
  t.ok(b4a.equals((await getBitfieldPages(a, 1))[0], tailPage(new Set([0]))), 'pages committed')
  t.is((await getHints(a)).tailContiguousLength, 1, 'tail committed')
  t.alike(await getHints(b), committedB, 'uninvolved default stays untouched')

  await a.close()
  await b.close()
})

test('overlapping atom and ordinary writes keep submission order', async (t) => {
  const s = await create(t)
  t.teardown(async () => {
    await s.close()
  })

  const a = await s.createCore({ key: b4a.alloc(32, 36), discoveryKey: b4a.alloc(32, 36) })
  const b = await s.createCore({ key: b4a.alloc(32, 37), discoveryKey: b4a.alloc(32, 37) })

  const atom = s.createAtom()
  const atomA = a.atomize(atom)
  const atomB = b.atomize(atom)

  {
    const tx = atomA.write()
    tx.putBitfieldPage(0, tailPage(new Set([0])))
    tx.setHead(tailHead(1))
    await tx.flush()
  }
  {
    const tx = atomB.write()
    tx.putBitfieldPage(0, tailPage(new Set([0])))
    tx.setHead(tailHead(1))
    await tx.flush()
  }

  const atomic = atom.flush()

  const tx = b.write()
  tx.putBitfieldPage(0, tailPage(new Set([0, 1])))
  tx.setHead(tailHead(2))
  const ordinary = tx.flush()

  await Promise.all([atomic, ordinary])

  t.is((await getHead(b)).length, 2, 'the later ordinary write wins on the shared core')
  t.ok(
    b4a.equals((await getBitfieldPages(b, 1))[0], tailPage(new Set([0, 1]))),
    'the later page wins'
  )
  t.is((await getHints(b)).tailContiguousLength, 2, 'the later tail wins')
  t.is((await getHead(a)).length, 1, 'the atom still commits the independent core')
  t.is((await getHints(a)).tailContiguousLength, 1, 'the atom tail is published')

  await a.close()
  await b.close()
})

test('a later block-only write keeps submission order with a mixed batch', async (t) => {
  const core = await createCore(t)

  const mixed = core.write()
  mixed.putBlock(0, b4a.from('mixed'))
  mixed.putBitfieldPage(0, tailPage(new Set([0])))
  mixed.setHead(tailHead(1))
  const first = mixed.flush()

  const later = core.write()
  later.putBlock(0, b4a.from('later'))
  const second = later.flush()

  await Promise.all([first, second])

  const rx = core.read()
  const blockPromise = rx.getBlock(0)
  const headPromise = rx.getHead()
  const hintsPromise = rx.getHints()
  rx.tryFlush()

  t.is(b4a.toString(await blockPromise), 'later', 'the later block write wins')
  t.is((await headPromise).length, 1, 'the earlier mixed batch still wrote its head')
  t.is((await hintsPromise).tailContiguousLength, 1, 'the earlier mixed batch derived its tail')
})

test('atom tail includes an ordinary clear on a page it did not touch', async (t) => {
  const s = await create(t)
  t.teardown(async () => {
    await s.close()
  })

  const core = await s.createCore({ key: b4a.alloc(32, 34), discoveryKey: b4a.alloc(32, 34) })
  const length = 32768 + 8

  {
    const tx = core.write()
    tx.putBitfieldPage(0, b4a.alloc(4096, 0xff))
    tx.putBitfieldPage(1, tailPage(new Set([0, 1, 2, 3, 4, 5, 6, 7])))
    tx.setHead(tailHead(length))
    await tx.flush()
  }
  t.is((await getHints(core)).tailContiguousLength, length, 'sanity check: fully contiguous')

  const atom = core.createAtom()
  const atomCore = core.atomize(atom)
  {
    const tx = atomCore.write()
    tx.putBitfieldPage(1, tailPage(new Set([0, 1, 2, 3, 4, 5, 6, 7])))
    await tx.flush()
  }

  {
    const tx = core.write()
    tx.deleteBitfieldPageRange(0, 1)
    await tx.flush()
  }
  t.is((await getHints(core)).tailContiguousLength, 8, 'ordinary clear persisted')

  await atom.flush()
  t.is((await getHints(core)).tailContiguousLength, 8, 'tail reflects both pages')

  await core.close()
})

test('named session writes do not change the default tail', async (t) => {
  const s = await create(t)
  t.teardown(async () => {
    await s.close()
  })

  const core = await s.createCore({ key: b4a.alloc(32, 35), discoveryKey: b4a.alloc(32, 35) })
  {
    const tx = core.write()
    tx.putBitfieldPage(0, tailPage(new Set([5, 6, 7])))
    tx.setHead(tailHead(8))
    await tx.flush()
  }
  const before = await getHints(core)

  const named = await core.createSession('named', null)
  {
    const tx = named.write()
    tx.putBitfieldPage(0, tailPage(new Set([0, 1, 2, 3, 4, 5, 6, 7])))
    tx.setHead(tailHead(8))
    tx.setHints({ contiguousLength: 8 })
    await tx.flush()
  }

  t.alike(await getHints(core), before, 'default hints unchanged')
  t.is((await getHints(named)).contiguousLength, 8, 'named writes went to the named pointer')

  await named.close()
  await core.close()
})
