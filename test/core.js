const test = require('brittle')
const b4a = require('b4a')
const {
  createCore,
  create,
  writeBlocks,
  readBlocks,
  getHead,
  getHints,
  getBitfieldPages,
  tailPage,
  tailHead
} = require('./helpers')

const HypercoreStorage = require('../')
const hintsCodec = require('../lib/hints.js')
const { deriveTail } = require('../lib/tail.js')
const { core: keys } = require('../lib/keys.js')

test('read and write hypercore blocks', async (t) => {
  const core = await createCore(t)
  await writeBlocks(core, 2)

  const rx = core.read()
  const proms = [rx.getBlock(0), rx.getBlock(1), rx.getBlock(2)]
  rx.tryFlush()
  const res = await Promise.all(proms)
  t.is(b4a.toString(res[0]), 'block0')
  t.is(b4a.toString(res[1]), 'block1')
  t.is(res[2], null)
})

test('read and write hypercore blocks across multiple cores', async (t) => {
  const storage = await create(t)
  const keys0 = {
    key: b4a.from('0'.repeat(64), 'hex'),
    discoveryKey: b4a.from('a'.repeat(64), 'hex')
  }
  const keys1 = {
    key: b4a.from('1'.repeat(64), 'hex'),
    discoveryKey: b4a.from('b'.repeat(64), 'hex')
  }
  const keys2 = {
    key: b4a.from('2'.repeat(64), 'hex'),
    discoveryKey: b4a.from('c'.repeat(64), 'hex')
  }

  const [core0, core1, core2] = await Promise.all([
    storage.createCore(keys0),
    storage.createCore(keys1),
    storage.createCore(keys2)
  ])

  await Promise.all([
    writeBlocks(core0, 2, { pre: 'core0-' }),
    writeBlocks(core1, 2, { pre: 'core1-' }),
    writeBlocks(core2, 2, { pre: 'core2-' })
  ])

  const rx0 = core0.read()
  const rx1 = core1.read()
  const rx2 = core2.read()
  const p = Promise.all([
    rx0.getBlock(0),
    rx0.getBlock(1),
    rx1.getBlock(0),
    rx1.getBlock(1),
    rx2.getBlock(0),
    rx2.getBlock(1)
  ])
  rx0.tryFlush()
  rx1.tryFlush()
  rx2.tryFlush()

  const [c0Block0, c0Block1, c1Block0, c1Block1, c2Block0, c2Block1] = await p
  t.is(b4a.toString(c0Block0), 'core0-block0')
  t.is(b4a.toString(c0Block1), 'core0-block1')
  t.is(b4a.toString(c1Block0), 'core1-block0')
  t.is(b4a.toString(c1Block1), 'core1-block1')
  t.is(b4a.toString(c2Block0), 'core2-block0')
  t.is(b4a.toString(c2Block1), 'core2-block1')

  await Promise.all([core0.close(), core1.close(), core2.close()])
  await storage.close()
})

test('delete hypercore block', async (t) => {
  const core = await createCore(t)
  await writeBlocks(core, 2)

  const tx = core.write()

  tx.deleteBlock(0)
  tx.deleteBlock(2) // doesn't exist
  await tx.flush()

  const rx = core.read()
  const p = Promise.all([rx.getBlock(0), rx.getBlock(1), rx.getBlock(2)])
  rx.tryFlush()
  const [res0, res1, res2] = await p
  t.is(res0, null)
  t.is(b4a.toString(res1), 'block1')
  t.is(res2, null)
})

test('delete hypercore block range', async (t) => {
  const core = await createCore(t)
  await writeBlocks(core, 4)

  const tx = core.write()

  tx.deleteBlockRange(1, 3)
  await tx.flush()

  const rx = core.read()
  const p = Promise.all([rx.getBlock(0), rx.getBlock(1), rx.getBlock(2), rx.getBlock(3)])
  rx.tryFlush()
  const [res0, res1, res2, res3] = await p
  t.is(b4a.toString(res0), 'block0')
  t.is(res1, null)
  t.is(res2, null)
  t.is(b4a.toString(res3), 'block3')
})

test('put and get tree node', async (t) => {
  const core = await createCore(t)

  const node1 = {
    index: 0,
    size: 1,
    hash: b4a.from('a'.repeat(64), 'hex')
  }
  const node2 = {
    index: 1,
    size: 10,
    hash: b4a.from('b'.repeat(64), 'hex')
  }

  const tx = core.write()
  tx.putTreeNode(node1)
  tx.putTreeNode(node2)
  await tx.flush()

  const rx = core.read()
  const p = Promise.all([rx.getTreeNode(0), rx.getTreeNode(1), rx.getTreeNode(2)])
  rx.tryFlush()
  const [res0, res1, res2] = await p

  t.alike(res0, node1)
  t.alike(res1, node2)
  t.is(res2, null)
})

test('delete tree node', async (t) => {
  const core = await createCore(t)

  const node0 = {
    index: 0,
    size: 1,
    hash: b4a.from('a'.repeat(64), 'hex')
  }
  const node1 = {
    index: 1,
    size: 10,
    hash: b4a.from('b'.repeat(64), 'hex')
  }

  {
    const tx = core.write()
    tx.putTreeNode(node0)
    tx.putTreeNode(node1)
    await tx.flush()
  }

  {
    const tx = core.write()
    tx.deleteTreeNode(0)
    tx.deleteTreeNode(10) // Doesn't exist
    await tx.flush()
  }

  const rx = core.read()
  const p = Promise.all([rx.getTreeNode(0), rx.getTreeNode(1), rx.getTreeNode(2)])
  rx.tryFlush()
  const [res0, res1] = await p

  t.is(res0, null)
  t.alike(res1, node1)
})

test('delete tree node range', async (t) => {
  const core = await createCore(t)

  const node0 = {
    index: 0,
    size: 1,
    hash: b4a.from('a'.repeat(64), 'hex')
  }
  const node1 = {
    index: 1,
    size: 10,
    hash: b4a.from('b'.repeat(64), 'hex')
  }
  const node2 = {
    index: 2,
    size: 20,
    hash: b4a.from('c'.repeat(64), 'hex')
  }
  const node3 = {
    index: 3,
    size: 30,
    hash: b4a.from('d'.repeat(64), 'hex')
  }

  {
    const tx = core.write()
    tx.putTreeNode(node0)
    tx.putTreeNode(node1)
    tx.putTreeNode(node2)
    tx.putTreeNode(node3)
    await tx.flush()
  }

  {
    const tx = core.write()
    tx.deleteTreeNodeRange(1, 3)
    await tx.flush()
  }

  const rx = core.read()
  const p = Promise.all([
    rx.getTreeNode(0),
    rx.getTreeNode(1),
    rx.getTreeNode(2),
    rx.getTreeNode(3)
  ])
  rx.tryFlush()
  const [res0, res1, res2, res3] = await p

  t.alike(res0, node0)
  t.is(res1, null)
  t.is(res2, null)
  t.alike(res3, node3)
})

test('set and get auth', async (t) => {
  const core = await createCore(t)

  {
    const rx = core.read()
    const p = rx.getAuth()
    rx.tryFlush()
    const initAuth = await p
    t.alike(
      initAuth,
      {
        key: b4a.alloc(32),
        discoveryKey: b4a.alloc(32),
        manifest: null,
        keyPair: null,
        encryptionKey: null
      },
      'fresh core auth'
    )
  }

  {
    const tx = core.write()
    t.execution(
      () =>
        tx.setAuth({
          key: b4a.alloc(32),
          discoveryKey: b4a.alloc(32),
          manifest: null,
          keyPair: {
            publicKey: b4a.alloc(32),
            secretKey: null
          },
          encryptionKey: b4a.from('a'.repeat(64, 'hex'))
        }),
      "auth's secretKey can be null"
    )
    await tx.flush()
  }

  {
    const tx = core.write()
    tx.setAuth({
      key: b4a.alloc(32),
      discoveryKey: b4a.alloc(32),
      manifest: null,
      keyPair: null,
      encryptionKey: b4a.from('a'.repeat(64, 'hex'))
    })
    await tx.flush()
  }

  {
    const rx = core.read()
    const p = rx.getAuth()
    rx.tryFlush()
    t.alike(
      await p,
      {
        key: b4a.alloc(32),
        discoveryKey: b4a.alloc(32),
        manifest: null,
        keyPair: null,
        encryptionKey: b4a.from('a'.repeat(64, 'hex'))
      },
      'updated auth'
    )
  }
})

test('set and get hypercore sessions', async (t) => {
  const core = await createCore(t)
  {
    const rx = core.read()
    const p = rx.getSessions()
    rx.tryFlush()
    t.alike(await p, null, 'No sessions on init core')
  }

  {
    const tx = core.write()
    tx.setSessions([
      { name: 'session0', dataPointer: 0 },
      { name: 'session1', dataPointer: 1 }
    ])
    await tx.flush()
  }

  {
    const rx = core.read()
    const p = rx.getSessions()
    rx.tryFlush()
    t.alike(await p, [
      { name: 'session0', dataPointer: 0 },
      { name: 'session1', dataPointer: 1 }
    ])
  }
})

test('set and get hypercore head', async (t) => {
  const core = await createCore(t)
  {
    const rx = core.read()
    const p = rx.getHead()
    rx.tryFlush()
    t.alike(await p, null, 'No head on init core')
  }

  {
    const tx = core.write()
    tx.setHead({
      fork: 1,
      length: 3,
      rootHash: b4a.from('a'.repeat(64), 'hex'),
      signature: b4a.from('b'.repeat(64), 'hex')
    })
    await tx.flush()
  }

  {
    const rx = core.read()
    const p = rx.getHead()
    rx.tryFlush()
    t.alike(
      await p,
      {
        fork: 1,
        length: 3,
        rootHash: b4a.from('a'.repeat(64), 'hex'),
        signature: b4a.from('b'.repeat(64), 'hex'),
        timestamp: 0
      },
      'updated head'
    )
  }
})

test('set and get hypercore dependency', async (t) => {
  const core = await createCore(t)
  {
    const rx = core.read()
    const p = rx.getDependency()
    rx.tryFlush()
    t.alike(await p, null, 'No dependency on init core')
  }

  {
    const tx = core.write()
    tx.setDependency({
      dataPointer: 1,
      length: 3
    })
    await tx.flush()
  }

  {
    const rx = core.read()
    const p = rx.getDependency()
    rx.tryFlush()
    t.alike(
      await p,
      {
        dataPointer: 1,
        length: 3
      },
      'updated dependency'
    )
  }
})

test('core - setDependencyHead()', async (t) => {
  const core = await createCore(t)

  {
    const batch1 = await core.createSession('batch1', null)
    const batch2 = await batch1.createSession('batch2', null)

    t.is(batch2.core.dependencies.length, 2, 'deps setup with 2')

    const prevHead = batch2.core.dependencies[batch2.core.dependencies.length - 1]
    batch2.setDependencyHead({
      dataPointer: prevHead.dataPointer, // will match existing dep
      length: prevHead.length + 1
    })
    t.is(batch2.core.dependencies.length, 2, 'still has 2 deps')
    const newHead = batch2.core.dependencies[batch2.core.dependencies.length - 1]
    t.alike(newHead, { ...prevHead, length: prevHead.length + 1 }, 'set head dep correctly')

    const firstDep = batch2.core.dependencies[0]
    batch2.setDependencyHead({
      dataPointer: firstDep.dataPointer, // will match existing dep
      length: firstDep.length + 1
    })
    t.is(batch2.core.dependencies.length, 1, 'truncated deps to first')
    const newHead2 = batch2.core.dependencies[batch2.core.dependencies.length - 1]
    t.alike(newHead2, { ...firstDep, length: firstDep.length + 1 }, 'set head dep correctly')

    const unseenDep = {
      dataPointer: 1337, // wont match
      length: 42
    }
    batch2.setDependencyHead(unseenDep)
    t.is(batch2.core.dependencies.length, 1, 'cleared deps & overwrote')
    t.alike(batch2.core.dependencies, [unseenDep], 'set head dep correctly')

    batch2.setDependencyHead(null)
    t.is(batch2.core.dependencies.length, 0, 'cleared deps')
    t.alike(batch2.core.dependencies, [], 'no deps')
  }
})

test('core - deleteBatches()', async (t) => {
  const core = await createCore(t)
  await writeBlocks(core, 2)

  {
    const rx = core.read()
    const sessionsPromise = rx.getSessions()
    rx.tryFlush()
    t.alike(await sessionsPromise, null, 'null to start')
  }

  {
    const batch1 = await core.createSession('batch1', null)
    await writeBlocks(batch1, 2, { pre: 'batch1-', start: 2 })
    const batch2 = await batch1.createSession('batch2', null)
    await writeBlocks(batch2, 2, { pre: 'batch2-', start: 4 })

    t.alike(core.core.dependencies, [], 'core has no deps')
    t.alike(batch1.core.dependencies, [{ dataPointer: 0, length: 0 }], 'batch 1 has core as dep')
    t.alike(
      batch2.core.dependencies,
      [
        { dataPointer: 0, length: 0 },
        { dataPointer: 1, length: 0 }
      ],
      'batch 2 has batch 1 & core as dep'
    )

    await core.deleteSessions()

    const rx = core.read()
    const sessionsPromise = rx.getSessions()
    rx.tryFlush()
    t.alike(await sessionsPromise, [], 'empty array to end')

    // hack for testing, usually only accessible via corestore API
    const ex = await core.constructor.export(
      { corePointer: core.core.corePointer, dataPointer: core.core.dataPointer, dependencies: [] },
      core.db,
      { batches: true }
    )
    t.is(ex.data.length, 1, 'only the core')
  }
})

test('set and get hypercore hints', async (t) => {
  const core = await createCore(t)
  {
    const rx = core.read()
    const p = rx.getHints()
    rx.tryFlush()
    t.alike(
      await p,
      { contiguousLength: 0, remoteContiguousLength: 0, recovering: 0, tailContiguousLength: 0 },
      'new core is seeded with a known zero tail'
    )
  }

  {
    const tx = core.write()
    tx.setHints({
      contiguousLength: 2,
      remoteContiguousLength: 1
    })
    await tx.flush()
  }

  {
    const rx = core.read()
    const p = rx.getHints()
    rx.tryFlush()
    const e = {
      contiguousLength: 2,
      remoteContiguousLength: 1,
      recovering: 0,
      tailContiguousLength: 0
    }
    t.alike(await p, e, 'updated hints')
  }
})

test('hints codec keeps legacy fields and distinguishes an absent tail', (t) => {
  const legacy = hintsCodec.decode(b4a.from('07020304', 'hex'))
  t.alike(
    { ...legacy },
    { contiguousLength: 2, remoteContiguousLength: 3, recovering: 4 },
    'old bytes decode to the three old fields'
  )
  t.absent(legacy.tailContiguousLength, 'legacy hints have no tail')

  const unknown = hintsCodec.decode(
    hintsCodec.encode({ contiguousLength: 2, remoteContiguousLength: 3, recovering: 4 })
  )
  t.absent(unknown.tailContiguousLength, 'an omitted tail stays absent')

  const zero = hintsCodec.decode(hintsCodec.encode({ ...unknown, tailContiguousLength: 0 }))
  t.is(zero.tailContiguousLength, 0, 'a known zero round-trips as a number')

  const five = hintsCodec.decode(hintsCodec.encode({ ...unknown, tailContiguousLength: 5 }))
  t.is(five.tailContiguousLength, 5, 'a known five round-trips as a number')

  t.not(
    b4a.compare(
      hintsCodec.encode({ ...unknown, tailContiguousLength: 0 }),
      hintsCodec.encode(unknown)
    ),
    0,
    'zero encodes differently from absence'
  )
  t.is(hintsCodec.decode(null), null, 'null stays null')
})

test('hints codec reads inherited and non-enumerable fields', (t) => {
  const input = Object.create({ contiguousLength: 2 })
  Object.defineProperty(input, 'remoteContiguousLength', { value: 3 })
  input.recovering = 4
  input.tailContiguousLength = 0

  t.alike(hintsCodec.decode(hintsCodec.encode(input)), {
    contiguousLength: 2,
    remoteContiguousLength: 3,
    recovering: 4,
    tailContiguousLength: 0
  })
})

test('hints codec reads fields through the original receiver', (t) => {
  class Hints {
    #contiguous = 2

    get contiguousLength() {
      return this.#contiguous
    }
  }

  const input = new Hints()
  input.remoteContiguousLength = 3
  input.recovering = 4

  let encoded = null
  try {
    encoded = hintsCodec.encode(input)
  } catch (err) {
    t.fail(err.message)
  }

  t.alike(hintsCodec.decode(encoded), {
    contiguousLength: 2,
    remoteContiguousLength: 3,
    recovering: 4
  })
})

test('hints codec keeps a non-writable explicit zero', (t) => {
  const input = Object.freeze({
    contiguousLength: 2,
    remoteContiguousLength: 3,
    recovering: 4,
    tailContiguousLength: 0
  })

  t.is(hintsCodec.decode(hintsCodec.encode(input)).tailContiguousLength, 0)
})

test('derive tail on an empty core reads nothing', async (t) => {
  let reads = 0
  const tail = await deriveTail(0, () => {
    reads++
    return null
  })

  t.is(tail, 0)
  t.is(reads, 0)
})

test('derive tail stops at a missing page', async (t) => {
  const reads = []
  const tail = await deriveTail(5, (index) => {
    reads.push(index)
    return null
  })

  t.is(tail, 0)
  t.alike(reads, [0], 'one page read')
})

test('derive tail crosses pages until the first unset bit', async (t) => {
  const page0 = b4a.alloc(4096)
  const page1 = b4a.alloc(4096)
  page0[4095] = 0x80 // bit 32767
  page1[0] = 0xff // bits 32768..32775, including padding above the head

  const reads = []
  const tail = await deriveTail(32770, (index) => {
    reads.push(index)
    return index === 0 ? page0 : page1
  })

  t.is(tail, 3, 'suffix 32767..32769')
  t.alike(reads, [1, 0], 'walked down across the page boundary')
})

test('derive tail treats absent page bytes as unset', async (t) => {
  t.is(await deriveTail(20, () => b4a.from([0x01])), 0)
})

test('derive tail reuses a known suffix without reading old pages', async (t) => {
  const PAGE = 32768
  const reads = []
  const tail = await deriveTail(
    PAGE * 3 + 2,
    (index) => {
      reads.push(index)
      return index === 3 ? b4a.from([0x03]) : null
    },
    { length: PAGE * 3, tail: PAGE * 3, touched: [] }
  )

  t.is(tail, PAGE * 3 + 2)
  t.alike(reads, [3], 'only the appended page was read')
})

test('derive tail appends across a page onto a known suffix', async (t) => {
  const PAGE = 32768
  const full = b4a.alloc(4096, 0xff)
  const reads = []
  const tail = await deriveTail(
    PAGE * 4 + 2,
    (index) => {
      reads.push(index)
      return index === 4 ? b4a.from([0x03]) : index === 3 ? full : null
    },
    { length: PAGE * 3, tail: PAGE * 3, touched: [] }
  )

  t.is(tail, PAGE * 4 + 2)
  t.alike(reads, [4, 3], 'only the two appended pages were read')
})

test('derive tail lands on the highest rewritten page', async (t) => {
  const PAGE = 32768
  const full = b4a.alloc(4096, 0xff)

  for (const touched of [
    [[1, 3]],
    [
      [1, 2],
      [2, 3]
    ]
  ]) {
    const reads = []
    const tail = await deriveTail(
      PAGE * 4,
      (index) => {
        reads.push(index)
        return index === 1 ? full : null
      },
      { length: PAGE * 4, tail: PAGE * 4, touched }
    )

    t.is(tail, PAGE, `page 2 is the gap for ${JSON.stringify(touched)}`)
    t.alike(reads, [2], `the highest rewritten page is read first for ${JSON.stringify(touched)}`)
  }

  {
    const reads = []
    const tail = await deriveTail(
      PAGE * 4,
      (index) => {
        reads.push(index)
        return full
      },
      {
        length: PAGE * 4,
        tail: PAGE * 4,
        touched: [
          [1, 2],
          [2, 3]
        ]
      }
    )

    t.is(tail, PAGE * 4, 'adjacent spans merge and stay set')
    t.alike(reads, [2, 1], 'both rewritten pages after the merge are read')
  }
})

test('derive tail appends into a rewritten last page above a lower gap', async (t) => {
  const PAGE = 32768
  const full = b4a.alloc(4096, 0xff)
  const lower = b4a.alloc(4096, 0xff)
  lower[0] = 0xdf // page 11: bit 5 cleared, every higher bit set

  const reads = []
  const tail = await deriveTail(
    PAGE * 1000 + 2,
    (index) => {
      reads.push(index)
      if (index === 1000) return b4a.from([0x03]) // previous tail block plus the new one
      if (index === 11) return lower
      if (index === 10) return full
      return null
    },
    {
      length: PAGE * 1000 + 1,
      tail: PAGE * 1000 + 1,
      touched: [
        [10, 12],
        [1000, 1001]
      ]
    }
  )

  t.is(tail, PAGE * 989 - 4, 'stops at the cleared bit on the highest rewritten page')
  t.alike(reads, [1000, 11], 'only the partial last page and the highest rewritten page')
})

test('derive tail reuses the previous gap only while untouched', async (t) => {
  const page = b4a.from([0x1b]) // bits 0, 1, 3 and 4 set, bit 2 cleared
  const reads = []
  const getPage = (index) => {
    reads.push(index)
    return page
  }

  t.is(await deriveTail(5, getPage, { length: 5, tail: 2, touched: [] }), 2)
  t.alike(reads, [], 'an untouched gap needs no read')

  t.is(await deriveTail(5, getPage, { length: 5, tail: 2, touched: [[0, 1]] }), 2)
  t.alike(reads, [0], 'a rewritten gap is re-read')
})

test('derive tail sees an older bit cleared in a rewritten page', async (t) => {
  const page = b4a.from([0x1b]) // bits 0, 1, 3 and 4 set, bit 2 cleared
  const tail = await deriveTail(5, () => page, {
    length: 5,
    tail: 5,
    touched: [[0, 1]]
  })

  t.is(tail, 2, 'the cleared bit shortens the suffix')
})

test('derive tail on a truncated unchanged suffix reads nothing', async (t) => {
  let reads = 0
  const tail = await deriveTail(
    50,
    () => {
      reads++
      return null
    },
    { length: 100, tail: 100, touched: [] }
  )

  t.is(tail, 50)
  t.is(reads, 0)
})

test('set and get hypercore userdata', async (t) => {
  const core = await createCore(t)
  {
    const rx = core.read()
    const p = rx.getUserData()
    rx.tryFlush()
    t.alike(await p, null, 'No userdata on init core')
  }

  {
    const tx = core.write()
    tx.putUserData('key', 'value')
    tx.putUserData('key2', 'value2')
    await tx.flush()
  }

  {
    const rx = core.read()
    const p = Promise.all([rx.getUserData('key'), rx.getUserData('key2'), rx.getUserData('no-key')])
    rx.tryFlush()
    const [data1, data2, data3] = await p

    t.is(b4a.toString(data1), 'value')
    t.is(b4a.toString(data2), 'value2')
    t.is(data3, null)
  }
})

test('delete hypercore userdata', async (t) => {
  const core = await createCore(t)

  {
    const tx = core.write()
    tx.putUserData('key', 'value')
    tx.putUserData('key2', 'value2')
    await tx.flush()
  }

  {
    const rx = core.read()
    const p = Promise.all([rx.getUserData('key'), rx.getUserData('key2')])
    rx.tryFlush()
    const [data1, data2] = await p

    t.is(b4a.toString(data1), 'value', 'sanity check')
    t.is(b4a.toString(data2), 'value2', 'sanity check')
  }

  {
    const tx = core.write()
    tx.deleteUserData('key')
    await tx.flush()
  }

  {
    const rx = core.read()
    const p = Promise.all([rx.getUserData('key'), rx.getUserData('key2')])
    rx.tryFlush()
    const [data1, data2] = await p

    t.is(data1, null, 'deleted')
    t.is(b4a.toString(data2), 'value2')
  }
})

test('set and get bitfield page', async (t) => {
  const core = await createCore(t)

  {
    // Note: not sure these values are valid bitfield data
    // but the API seems to accept generic buffers
    const tx = core.write()
    tx.putBitfieldPage(0, 'bitfield-data-1')
    tx.putBitfieldPage(1, 'bitfield-data-2')
    await tx.flush()
  }

  {
    const rx = core.read()
    const p = Promise.all([rx.getBitfieldPage(0), rx.getBitfieldPage(1), rx.getBitfieldPage(2)])
    rx.tryFlush()
    const [data1, data2, data3] = await p

    t.is(b4a.toString(data1), 'bitfield-data-1')
    t.is(b4a.toString(data2), 'bitfield-data-2')
    t.is(data3, null)
  }
})

test('delete bitfield page', async (t) => {
  const core = await createCore(t)

  {
    const tx = core.write()
    tx.putBitfieldPage(0, 'bitfield-data-1')
    tx.putBitfieldPage(1, 'bitfield-data-2')
    await tx.flush()
  }

  {
    const rx = core.read()
    const p = Promise.all([rx.getBitfieldPage(0), rx.getBitfieldPage(1)])
    rx.tryFlush()
    const [data1, data2] = await p

    t.is(b4a.toString(data1), 'bitfield-data-1', 'sanity check')
    t.is(b4a.toString(data2), 'bitfield-data-2', 'sanity check')
  }

  {
    const tx = core.write()
    tx.deleteBitfieldPage(0)
    await tx.flush()
  }

  {
    const rx = core.read()
    const p = Promise.all([rx.getBitfieldPage(0), rx.getBitfieldPage(1)])
    rx.tryFlush()
    const [data1, data2] = await p

    t.is(data1, null, 'deleted')
    t.is(b4a.toString(data2), 'bitfield-data-2', 'sanity check')
  }
})

test('delete bitfield page range', async (t) => {
  const core = await createCore(t)

  {
    const tx = core.write()
    tx.putBitfieldPage(0, 'bitfield-data-1')
    tx.putBitfieldPage(1, 'bitfield-data-2')
    tx.putBitfieldPage(2, 'bitfield-data-3')
    tx.putBitfieldPage(3, 'bitfield-data-4')
    await tx.flush()
  }

  {
    const rx = core.read()
    const p = Promise.all([
      rx.getBitfieldPage(0),
      rx.getBitfieldPage(1),
      rx.getBitfieldPage(2),
      rx.getBitfieldPage(3)
    ])
    rx.tryFlush()
    const [data1, data2, data3, data4] = await p

    t.is(b4a.toString(data1), 'bitfield-data-1', 'sanity check')
    t.is(b4a.toString(data2), 'bitfield-data-2', 'sanity check')
    t.is(b4a.toString(data3), 'bitfield-data-3', 'sanity check')
    t.is(b4a.toString(data4), 'bitfield-data-4', 'sanity check')
  }

  {
    const tx = core.write()
    tx.deleteBitfieldPageRange(1, 3)
    await tx.flush()
  }

  {
    const rx = core.read()
    const p = Promise.all([
      rx.getBitfieldPage(0),
      rx.getBitfieldPage(1),
      rx.getBitfieldPage(2),
      rx.getBitfieldPage(3)
    ])
    rx.tryFlush()
    const [data1, data2, data3, data4] = await p

    t.is(b4a.toString(data1), 'bitfield-data-1')
    t.is(data2, null)
    t.is(data3, null)
    t.is(b4a.toString(data4), 'bitfield-data-4')
  }
})

test('set and get mark', async (t) => {
  const core = await createCore(t)

  {
    const tx = core.write()
    tx.putMark(0, 'mark-data-1')
    tx.putMark(1, 'mark-data-2')
    tx.putMark(2, 'mark-data-3')
    tx.putMark(3, 'mark-data-4')
    await tx.flush()
  }

  {
    const rx = core.read()
    const p = Promise.all([
      rx.getMark(0),
      rx.getMark(1),
      rx.getMark(2),
      rx.getMark(3),
      rx.getMark(4)
    ])
    rx.tryFlush()
    const [mark1, mark2, mark3, mark4, mark5] = await p

    t.is(b4a.toString(mark1), 'mark-data-1', 'sanity check')
    t.is(b4a.toString(mark2), 'mark-data-2', 'sanity check')
    t.is(b4a.toString(mark3), 'mark-data-3', 'sanity check')
    t.is(b4a.toString(mark4), 'mark-data-4', 'sanity check')
    t.absent(mark5, 'returns falsy by default')
  }

  {
    const tx = core.write()
    tx.deleteMarkRange(1, 3)
    await tx.flush()
  }

  {
    const rx = core.read()
    const p = Promise.all([rx.getMark(0), rx.getMark(1), rx.getMark(2), rx.getMark(3)])
    rx.tryFlush()
    const [mark1, mark2, mark3, mark4] = await p

    t.is(b4a.toString(mark1), 'mark-data-1', 'sanity check')
    t.absent(mark2, 'sanity check')
    t.absent(mark3, 'sanity check')
    t.is(b4a.toString(mark4), 'mark-data-4', 'sanity check')
  }
})

test('delete mark', async (t) => {
  const core = await createCore(t)

  {
    const tx = core.write()
    tx.putMark(0, 'mark-data-1')
    tx.putMark(1, 'mark-data-2')
    await tx.flush()
  }

  {
    const rx = core.read()
    const p = Promise.all([rx.getMark(0), rx.getMark(1)])
    rx.tryFlush()
    const [mark1, mark2] = await p

    t.is(b4a.toString(mark1), 'mark-data-1', 'sanity check')
    t.is(b4a.toString(mark2), 'mark-data-2', 'sanity check')
  }

  {
    const tx = core.write()
    tx.deleteMark(1)
    await tx.flush()
  }

  {
    const rx = core.read()
    const p = Promise.all([rx.getMark(0), rx.getMark(1)])
    rx.tryFlush()
    const [mark1, mark2] = await p

    t.is(b4a.toString(mark1), 'mark-data-1', 'non-deleted page remains')
    t.absent(mark2, 'mark page was deleted')
  }
})

test('cannot open tx on snapshot', async (t) => {
  const core = await createCore(t)

  const snap = core.snapshot()
  t.exception(() => snap.write(), /Cannot open core tx on snapshot/)
})

test('cannot create sessions on snapshot', async (t) => {
  const core = await createCore(t)
  const snap = core.snapshot()

  await t.exception(async () => await snap.createSession(), /Cannot open core tx on snapshot/)
})

test('can resume a snapshot session, and that session is a snapshot too', async (t) => {
  const core = await createCore(t)
  await writeBlocks(core, 2)

  const snap = core.snapshot()
  const session = await core.createSession('sess', null)
  const sessionSnap = session.snapshot()

  t.is(session.snapshotted, false, 'sanity check')

  const initBlocks = [b4a.from('block0'), b4a.from('block1'), null]
  t.alike(await readBlocks(snap, 3), initBlocks, 'sanity check snap')
  t.alike(await readBlocks(session, 3), [null, null, null], 'sanity check session')
  t.alike(await readBlocks(sessionSnap, 3), [null, null, null], 'sanity check snap session')

  await writeBlocks(core, 1, { pre: 'core-', start: 2 })
  await writeBlocks(session, 1, { pre: 'sess-', start: 2 })
  t.alike(
    await readBlocks(session, 3),
    [null, null, b4a.from('sess-block2')],
    'session updated (sanity check)'
  )
  t.alike(
    await readBlocks(core, 3),
    [b4a.from('block0'), b4a.from('block1'), b4a.from('core-block2')],
    'core updated (sanity check)'
  )
  t.alike(await readBlocks(snap, 3), initBlocks, 'snap did not change (sanity check)')
  t.alike(
    await readBlocks(sessionSnap, 3),
    [null, null, null],
    'post-session snap did not change (sanity check)'
  )

  const resumedSnapSession = await sessionSnap.resumeSession('sess')
  const resumedSession = await core.resumeSession('sess')

  t.is(resumedSnapSession.snapshotted, true, 'resumed snapshot session is snapshot')
  t.is(resumedSession.snapshotted, false, 'resumed session is not snapshot')
  t.alike(
    await readBlocks(resumedSession, 3),
    [null, null, b4a.from('sess-block2')],
    'resumed session changed like original session'
  )
  t.alike(
    await readBlocks(resumedSnapSession, 3),
    [null, null, null],
    'resumed snap session did not change'
  )
})

test('create named sessions', async (t) => {
  const core = await createCore(t)

  const tx = core.write()

  tx.setHead({
    length: 10,
    fork: 0,
    rootHash: b4a.alloc(32),
    signature: null
  })

  await tx.flush()

  const a = await core.createSession('a', null)
  const b = await core.resumeSession('a')
  const c = await b.resumeSession('a')

  t.is(a.core.dependencies.length, 1)
  t.is(b.core.dependencies.length, 1)
  t.is(c.core.dependencies.length, 1)

  t.is(a.core.dependencies[0].length, 10)
  t.is(b.core.dependencies[0].length, 10)
  t.is(c.core.dependencies[0].length, 10)

  t.ok(HypercoreStorage.isParentStorage(a, core))
  t.ok(HypercoreStorage.isParentStorage(b, core))

  const head = {
    length: 10,
    fork: 0,
    rootHash: b4a.alloc(32),
    signature: null
  }

  const d = await a.createSession('d', head)

  t.absent(HypercoreStorage.isParentStorage(d, core))
})

test('export hypercore', async (t) => {
  const s = await create(t)
  const core = await s.createCore({
    key: b4a.alloc(32),
    discoveryKey: b4a.alloc(32)
  })

  // Note: not sure these values are valid bitfield data
  // but the API seems to accept generic buffers
  const head = {
    fork: 1,
    length: 3,
    rootHash: b4a.from('a'.repeat(64), 'hex'),
    signature: b4a.from('b'.repeat(64), 'hex'),
    timestamp: 0
  }

  const node0 = { index: 0, size: 1, hash: b4a.from('a'.repeat(64), 'hex') }
  const node1 = { index: 1, size: 10, hash: b4a.from('b'.repeat(64), 'hex') }

  const tx = core.write()

  tx.setHead(head)
  tx.setAuth({
    key: b4a.alloc(32),
    discoveryKey: b4a.alloc(32),
    manifest: null,
    keyPair: {
      secretKey: b4a.alloc(64, 1),
      publicKey: b4a.alloc(32, 2)
    },
    encryptionKey: b4a.from('a'.repeat(64), 'hex')
  })

  tx.putBitfieldPage(0, 'bitfield-data-0')
  tx.putBitfieldPage(1, 'bitfield-data-1')

  tx.putBlock(0, 'content0')
  tx.putBlock(1, 'content1')

  tx.putTreeNode(node0)
  tx.putTreeNode(node1)

  await tx.flush()

  const exported = await s.export(b4a.alloc(32))

  t.alike(exported.head, head)
  t.alike(exported.auth, {
    key: b4a.alloc(32),
    discoveryKey: b4a.alloc(32),
    manifest: null,
    keyPair: null,
    encryptionKey: b4a.from('a'.repeat(64), 'hex')
  })

  t.alike(exported.sessions, [])
  t.is(exported.data.length, 1)

  const session = exported.data[0]

  t.alike(session.blocks, [
    { index: 0, value: b4a.from('content0') },
    { index: 1, value: b4a.from('content1') }
  ])

  t.alike(session.tree, [node0, node1])

  t.alike(session.bitfield, [
    { index: 0, page: b4a.from('bitfield-data-0') },
    { index: 1, page: b4a.from('bitfield-data-1') }
  ])

  await core.close()
  await s.close()
})

test('export named sessions', async (t) => {
  const s = await create(t)
  const core = await s.createCore({
    key: b4a.alloc(32),
    discoveryKey: b4a.alloc(32)
  })

  const head = {
    length: 10,
    fork: 0,
    rootHash: b4a.alloc(32),
    signature: null
  }

  const node0 = { index: 0, size: 1, hash: b4a.from('a'.repeat(64), 'hex') }
  const node1 = { index: 1, size: 10, hash: b4a.from('b'.repeat(64), 'hex') }
  const node2 = { index: 2, size: 1, hash: b4a.from('c'.repeat(64), 'hex') }

  {
    const tx = core.write()

    tx.setHead(head)

    tx.putBitfieldPage(0, 'bitfield-data-0')
    tx.putBitfieldPage(1, 'bitfield-data-1')

    tx.putBlock(0, 'content0')
    tx.putBlock(1, 'content1')

    tx.putTreeNode(node0)
    tx.putTreeNode(node1)

    await tx.flush()
  }

  const session = await core.createSession('a', null)

  {
    const tx = session.write()

    tx.putBlock(2, 'content2')
    tx.putTreeNode(node2)
    tx.putBitfieldPage(1, 'bitfield-data-2')

    await tx.flush()
  }

  const exported = await s.export(b4a.alloc(32), { batches: true })

  t.alike(exported.sessions, ['a'])

  const batch = exported.data[1]

  t.alike(batch.blocks, [{ index: 2, value: b4a.from('content2') }])
  t.alike(batch.tree, [node2])
  t.alike(batch.bitfield, [{ index: 1, page: b4a.from('bitfield-data-2') }])

  await core.close()
  await session.close()
  await s.close()
})

test('compact core', async (t) => {
  const s = await create(t)
  const core = await s.createCore({
    key: b4a.alloc(32),
    discoveryKey: b4a.alloc(32)
  })

  const head = {
    length: 10,
    fork: 0,
    rootHash: b4a.alloc(32),
    signature: null
  }

  const node0 = { index: 0, size: 1, hash: b4a.from('a'.repeat(64), 'hex') }
  const node1 = { index: 1, size: 10, hash: b4a.from('b'.repeat(64), 'hex') }
  const node2 = { index: 2, size: 1, hash: b4a.from('c'.repeat(64), 'hex') }

  {
    const tx = core.write()

    tx.setHead(head)

    tx.putBitfieldPage(0, 'bitfield-data-0')
    tx.putBitfieldPage(1, 'bitfield-data-1')

    tx.putBlock(0, 'content0')
    tx.putBlock(1, 'content1')

    tx.putTreeNode(node0)
    tx.putTreeNode(node1)

    await tx.flush()
  }

  const session = await core.createSession('a', null)

  {
    const tx = session.write()

    tx.putBlock(2, 'content2')
    tx.putTreeNode(node2)
    tx.putBitfieldPage(1, 'bitfield-data-2')

    await tx.flush()
  }

  await t.execution(session.compact())
  await t.execution(core.compact())

  await core.close()
  await session.close()
  await s.close()
})

test('compact core reclaims space of cleared blocks', async (t) => {
  const s = await create(t)
  const core = await s.createCore({
    key: b4a.alloc(32),
    discoveryKey: b4a.alloc(32)
  })

  // measure only the block-key interval so the seeded hints record cannot mask reclamation
  const start = keys.block(core.core.dataPointer, 0)
  const end = keys.block(core.core.dataPointer, Infinity)

  await writeBlocks(core, 2)
  await s.db.flush()

  const before = await s.db.approximateSize(start, end)
  t.ok(before > 0, 'blocks take up space on disk')

  {
    const tx = core.write()
    tx.deleteBlockRange(0, -1)
    await tx.flush()
  }

  await s.db.flush()

  t.ok((await s.db.approximateSize(start, end)) >= before, 'clear alone does not reclaim space')

  await core.compact()

  t.is(await s.db.approximateSize(start, end), 0, 'compact reclaims space of cleared blocks')

  await core.close()
  await s.close()
})

// independent bit-by-bit oracle over a committed model
function tailOracle(bits, length) {
  let tail = 0
  while (tail < length && bits.has(length - 1 - tail)) tail++
  return tail
}

test('default tail is seeded only on a genuinely new core', async (t) => {
  const s = await create(t)
  t.teardown(async () => {
    await s.close()
  })

  const discoveryKey = b4a.alloc(32, 21)
  const core = await s.createCore({ key: b4a.alloc(32, 21), discoveryKey })
  t.alike(
    await getHints(core),
    { contiguousLength: 0, remoteContiguousLength: 0, recovering: 0, tailContiguousLength: 0 },
    'new default starts with a known zero tail'
  )

  const resumed = await s.resumeCore(discoveryKey)
  t.alike(await getHints(resumed), await getHints(core), 'resume does not reset the record')
  await resumed.close()

  const explicit = await s.createCore({
    key: b4a.alloc(32, 22),
    discoveryKey: b4a.alloc(32, 22),
    core: { corePointer: 7, dataPointer: 7 }
  })
  t.is(await getHints(explicit), null, 'a prepopulated explicit pointer is not seeded')
  await explicit.close()

  await core.close()
})

test('creation keeps hints when it reuses an occupied data pointer', async (t) => {
  const s = await create(t)
  t.teardown(async () => {
    await s.close()
  })

  const explicitKey = b4a.alloc(32, 32)
  const explicit = await s.createCore({
    key: explicitKey,
    discoveryKey: explicitKey,
    core: { corePointer: 7, dataPointer: 0 }
  })

  const page = tailPage(new Set([5, 6, 7]))
  {
    const tx = explicit.write()
    tx.putBitfieldPage(0, page)
    tx.setHead(tailHead(8))
    tx.setHints({ contiguousLength: 5, remoteContiguousLength: 2, recovering: 0 })
    await tx.flush()
  }

  const before = await getHints(explicit)
  t.alike(
    before,
    { contiguousLength: 5, remoteContiguousLength: 2, recovering: 0, tailContiguousLength: 3 },
    'explicit pointer holds a positive tail and live fields'
  )

  const implicitKey = b4a.alloc(32, 33)
  const implicit = await s.createCore({ key: implicitKey, discoveryKey: implicitKey })
  t.is(
    implicit.core.dataPointer,
    explicit.core.dataPointer,
    'implicit creation reuses the data pointer'
  )
  t.is(
    implicit.core.corePointer === explicit.core.corePointer,
    false,
    'core pointers stay distinct'
  )

  // raw committed hints before any getInfo call
  t.alike(await getHints(explicit), before, 'reuse keeps the live hint fields')
  t.is((await getHead(explicit)).length, 8, 'reuse keeps the committed head')
  t.ok(b4a.equals((await getBitfieldPages(explicit, 1))[0], page), 'reuse keeps the committed page')

  const infos = await s.getInfos([explicitKey, implicitKey])
  t.alike(infos[0].hints, before, 'the explicit key still sees the committed hints')
  t.alike(infos[1].hints, before, 'the reusing key sees the shared hints')

  await implicit.close()
  await explicit.close()
})

test('default tail follows committed head and bitfield changes', async (t) => {
  const s = await create(t)
  t.teardown(async () => {
    await s.close()
  })

  const discoveryKey = b4a.alloc(32, 23)
  const core = await s.createCore({ key: b4a.alloc(32, 23), discoveryKey })

  let bits = new Set()

  const check = async (length, expected) => {
    t.is(tailOracle(bits, length), expected, 'independent oracle')
    const hints = await getHints(core)
    t.is(hints.tailContiguousLength, expected, 'raw hint before getInfo')
    const info = await s.getInfo(discoveryKey)
    t.is(info.hints.tailContiguousLength, hints.tailContiguousLength, 'getInfo sees the same tail')
  }

  await check(0, 0)

  bits = new Set([5, 6, 7])
  {
    const tx = core.write()
    tx.putBitfieldPage(0, tailPage(bits))
    tx.setHead(tailHead(8))
    await tx.flush()
  }
  await check(8, 3)

  bits.add(4)
  {
    const tx = core.write()
    tx.putBitfieldPage(0, tailPage(bits))
    await tx.flush()
  }
  await check(8, 4)

  bits.delete(6)
  {
    const tx = core.write()
    tx.putBitfieldPage(0, tailPage(bits))
    await tx.flush()
  }
  await check(8, 1)

  {
    const tx = core.write()
    tx.setHead(tailHead(9))
    await tx.flush()
  }
  await check(9, 0)

  {
    const tx = core.write()
    tx.deleteHead()
    await tx.flush()
  }
  await check(0, 0)

  await core.close()
})

test('default tail overlays ordered page changes in one batch', async (t) => {
  const s = await create(t)
  t.teardown(async () => {
    await s.close()
  })

  const core = await s.createCore({ key: b4a.alloc(32, 24), discoveryKey: b4a.alloc(32, 24) })
  const all = new Set([0, 1, 2, 3, 4, 5, 6, 7])

  {
    const tx = core.write()
    tx.putBitfieldPage(0, tailPage(all))
    tx.setHead(tailHead(8))
    await tx.flush()
  }
  t.is((await getHints(core)).tailContiguousLength, 8, 'sanity check')

  {
    const tx = core.write()
    tx.putBitfieldPage(0, tailPage(new Set([1, 2])))
    tx.deleteBitfieldPageRange(0, 1)
    tx.putBitfieldPage(0, tailPage(new Set([7])))
    await tx.flush()
  }
  t.ok(b4a.equals((await getBitfieldPages(core, 1))[0], tailPage(new Set([7]))), 'last put wins')
  t.is((await getHints(core)).tailContiguousLength, 1, 'ordered overlay is derived once')

  {
    const tx = core.write()
    tx.deleteBitfieldPageRange(0, -1)
    tx.putBitfieldPage(0, tailPage(new Set([0, 1, 2, 3])))
    tx.putBitfieldPage(0, tailPage(new Set([0, 1])))
    tx.setHead(tailHead(2))
    await tx.flush()
  }
  t.is((await getHints(core)).tailContiguousLength, 2, 'repeated writes keep the final page')

  await core.close()
})

test('default tail is written in the same physical batch', async (t) => {
  const s = await create(t)
  t.teardown(async () => {
    await s.close()
  })

  const core = await s.createCore({ key: b4a.alloc(32, 25), discoveryKey: b4a.alloc(32, 25) })

  const write = core.db.write.bind(core.db)
  let batches = 0
  core.db.write = (opts) => {
    batches++
    return write(opts)
  }

  try {
    const tx = core.write()
    tx.putBitfieldPage(0, tailPage(new Set([5, 6, 7])))
    tx.setHead(tailHead(8))
    tx.setHints({ contiguousLength: 8 })
    await tx.flush()
  } finally {
    core.db.write = write
  }

  t.is(batches, 1, 'one physical batch, no repair flush')
  t.is((await getHints(core)).tailContiguousLength, 3, 'tail persisted')
  await core.close()
})

test('default tail survives hints-only rewrites', async (t) => {
  const s = await create(t)
  t.teardown(async () => {
    await s.close()
  })

  const core = await s.createCore({ key: b4a.alloc(32, 26), discoveryKey: b4a.alloc(32, 26) })
  {
    const tx = core.write()
    tx.putBitfieldPage(0, tailPage(new Set([5, 6, 7])))
    tx.setHead(tailHead(8))
    await tx.flush()
  }
  t.is((await getHints(core)).tailContiguousLength, 3, 'sanity check')

  {
    const tx = core.write()
    tx.setHints({
      contiguousLength: 8,
      remoteContiguousLength: 0,
      recovering: 0,
      tailContiguousLength: 99
    })
    await tx.flush()
  }
  t.is((await getHints(core)).tailContiguousLength, 3, 'a stale supplied tail is ignored')

  {
    const tx = core.write()
    tx.setHints({ contiguousLength: 8, remoteContiguousLength: 0, recovering: 0 })
    await tx.flush()
  }
  t.is((await getHints(core)).tailContiguousLength, 3, 'an omitted tail keeps the committed one')

  {
    const tx = core.write()
    t.is(tx.setSeed, undefined, 'a caller transaction cannot seed a tail')
    tx.putBitfieldPage(0, tailPage(new Set([4, 5, 6, 7])))
    tx.setHints({ contiguousLength: 8, tailContiguousLength: 99 }, 'seed')
    await tx.flush()
  }
  t.is((await getHints(core)).tailContiguousLength, 4, 'an extra argument cannot seed a tail')

  {
    const tx = core.write()
    tx.setHints({ contiguousLength: 8, tailContiguousLength: 77 }, 'seed')
    await tx.flush()
  }
  t.is((await getHints(core)).tailContiguousLength, 4, 'hints-only still keeps the committed tail')

  await core.close()
})

test('a default mutation publishes a tail when hints are missing', async (t) => {
  const s = await create(t)
  t.teardown(async () => {
    await s.close()
  })

  const core = await s.createCore({
    key: b4a.alloc(32, 30),
    discoveryKey: b4a.alloc(32, 30),
    core: { corePointer: 10, dataPointer: 10 }
  })
  t.is(await getHints(core), null, 'explicit pointer starts without a hints record')

  {
    const tx = core.write()
    tx.putBitfieldPage(0, tailPage(new Set([0, 1, 2, 3, 4, 5, 6, 7])))
    tx.setHead(tailHead(8))
    await tx.flush()
  }
  t.alike(
    await getHints(core),
    { contiguousLength: 0, remoteContiguousLength: 0, recovering: 0, tailContiguousLength: 8 },
    'the first mutation publishes the exact tail with the default fields'
  )

  {
    const tx = core.write()
    tx.putBitfieldPage(0, tailPage(new Set([0, 1, 2, 4, 5, 6, 7])))
    await tx.flush()
  }
  t.alike(
    await getHints(core),
    { contiguousLength: 0, remoteContiguousLength: 0, recovering: 0, tailContiguousLength: 4 },
    'later mutations keep the record current'
  )

  await core.close()
})

test('legacy hints-only rewrites keep unknown without a scan', async (t) => {
  const s = await create(t)
  t.teardown(async () => {
    await s.close()
  })

  const core = await s.createCore({
    key: b4a.alloc(32, 31),
    discoveryKey: b4a.alloc(32, 31),
    core: { corePointer: 11, dataPointer: 11 }
  })

  {
    const tx = core.write()
    tx.putBitfieldPage(0, tailPage(new Set([0, 1, 2, 3, 4, 5, 6, 7])))
    tx.setHead(tailHead(8))
    await tx.flush()
  }

  // overwrite the record with genuine legacy bytes (no tail flag), like pre-upgrade storage
  {
    const tx = core.db.write({ autoDestroy: true })
    tx.tryPut(keys.hints(core.core.dataPointer), b4a.from('07020304', 'hex'))
    await tx.flush()
  }
  t.alike(
    await getHints(core),
    { contiguousLength: 2, remoteContiguousLength: 3, recovering: 4 },
    'legacy record without a tail'
  )

  {
    const tx = core.write()
    tx.setHints({ contiguousLength: 2, remoteContiguousLength: 3, tailContiguousLength: 5 })
    await tx.flush()
  }
  const hints = await getHints(core)
  t.is(hints.contiguousLength, 2, 'the caller fields are kept')
  t.is('tailContiguousLength' in hints, false, 'unknown stays unknown without a scan')

  {
    const tx = core.write()
    tx.putBitfieldPage(0, tailPage(new Set([0, 1, 2, 3, 4, 5, 6])))
    await tx.flush()
  }
  t.is((await getHints(core)).tailContiguousLength, 0, 'a mutation fills the legacy record')
  t.is((await getHints(core)).contiguousLength, 2, 'legacy fields survive the mutation')

  await core.close()
})

test('setRecovering keeps committed tails and does not backfill', async (t) => {
  const s = await create(t)
  t.teardown(async () => {
    await s.close()
  })

  const core = await s.createCore({ key: b4a.alloc(32, 28), discoveryKey: b4a.alloc(32, 28) })
  {
    const tx = core.write()
    tx.putBitfieldPage(0, tailPage(new Set([5, 6, 7])))
    tx.setHead(tailHead(8))
    await tx.flush()
  }

  const legacy = await s.createCore({
    key: b4a.alloc(32, 29),
    discoveryKey: b4a.alloc(32, 29),
    core: { corePointer: 9, dataPointer: 9 }
  })
  {
    // genuine pre-upgrade record bytes: fields only, no tail flag
    const tx = legacy.db.write({ autoDestroy: true })
    tx.tryPut(keys.hints(legacy.core.dataPointer), b4a.from('07020304', 'hex'))
    await tx.flush()
  }

  await s.setRecovering()

  const hints = await getHints(core)
  t.is(hints.tailContiguousLength, 3, 'committed tail kept through recovering')
  t.ok(hints.recovering > 0, 'recovering was set')

  const legacyHints = await getHints(legacy)
  t.is(legacyHints.contiguousLength, 2, 'legacy fields kept through recovering')
  t.is('tailContiguousLength' in legacyHints, false, 'legacy tail stays unknown')
  t.ok(legacyHints.recovering > 0, 'legacy recovering was set')

  {
    const tx = core.write()
    tx.putBitfieldPage(0, tailPage(new Set([4, 5, 6, 7])))
    await tx.flush()
  }
  t.is((await getHints(core)).tailContiguousLength, 4, 'later writes still derive')

  await legacy.close()
  await core.close()
})

test('tail guard serializes one core and lets independent cores through', async (t) => {
  const s = await create(t)
  t.teardown(async () => {
    await s.close()
  })

  const View = require('../lib/view.js')
  const order = []
  let release
  let entered

  const gate = new Promise((resolve) => {
    release = resolve
  })
  const holding = new Promise((resolve) => {
    entered = resolve
  })

  const a = View.withLock(s.db, 0, async () => {
    order.push('a-start')
    entered()
    await gate
    order.push('a-end')
  })
  await holding

  const b = View.withLock(s.db, 0, () => {
    order.push('b')
  })
  const c = View.withLock(s.db, 1, () => {
    order.push('c')
  })
  const d = View.exclusive(s.db, () => {
    order.push('d')
  })

  await new Promise((resolve) => setImmediate(resolve))
  t.alike(order, ['a-start', 'c'], 'same core waits, independent core runs, lifecycle waits')

  release()
  await Promise.all([a, b, c, d])
  t.alike(order, ['a-start', 'c', 'a-end', 'b', 'd'], 'same-core publications stay ordered')
})
