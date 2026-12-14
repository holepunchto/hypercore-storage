const test = require('brittle')
const b4a = require('b4a')
const {
  createCore,
  createSeedCore,
  create,
  writeBlocks,
  readBlocks,
  getHead,
  getHints,
  getBitfieldPages,
  tailPage,
  tailHead,
  putTail
} = require('./helpers')

const HypercoreStorage = require('../')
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

    const before = core.db.stats.writeBatches
    await core.deleteSessions()
    t.is(core.db.stats.writeBatches - before, 1, 'deleteSessions uses one physical batch')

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

const PAGE = 32768

async function tailResult(length, pages = [], previous = null) {
  const reads = []
  const getPage = (page) => {
    reads.push(page)
    return pages[page] || null
  }
  return { tail: await deriveTail(length, getPage, previous), reads }
}

test('deriveTail reads edge cases', async (t) => {
  t.alike(await tailResult(0), { tail: 0, reads: [] }, 'empty core')
  t.alike(await tailResult(5), { tail: 0, reads: [0] }, 'missing page')
  t.alike(await tailResult(20, [b4a.from([0x01])]), { tail: 0, reads: [0] }, 'short page')
  t.alike(await tailResult(3, [b4a.from([0x05])]), { tail: 1, reads: [0] }, 'partial byte')
  const boundary = [tailPage([32767]), tailPage([0, 1, 2, 3, 4, 5, 6, 7])]
  t.alike(await tailResult(32770, boundary), { tail: 3, reads: [1, 0] }, 'crosses a page boundary')
})

test('deriveTail reuses cached suffixes and gaps', async (t) => {
  const full = b4a.alloc(4096, 0xff)
  const tiny = b4a.from([0x03])
  const previous = { length: PAGE * 3, tail: PAGE * 3, touched: [] }
  let result = await tailResult(PAGE * 3 + 2, { 3: tiny }, previous)
  t.alike(result, { tail: PAGE * 3 + 2, reads: [3] }, 'appended page only')
  result = await tailResult(PAGE * 4 + 2, { 3: full, 4: tiny }, previous)
  t.alike(result, { tail: PAGE * 4 + 2, reads: [4, 3] }, 'appends across a page')
  result = await tailResult(50, [], { length: 100, tail: 100, touched: [] })
  t.alike(result, { tail: 50, reads: [] }, 'truncated unchanged suffix')

  const pages = [b4a.from([0x1b])]
  result = await tailResult(5, pages, { length: 5, tail: 2, touched: [] })
  t.alike(result, { tail: 2, reads: [] }, 'untouched cached gap')
  result = await tailResult(5, pages, { length: 5, tail: 2, touched: [[0, 1]] })
  t.alike(result, { tail: 2, reads: [0] }, 'rewritten cached gap')
  result = await tailResult(5, pages, { length: 5, tail: 5, touched: [[0, 1]] })
  t.alike(result, { tail: 2, reads: [0] }, 'cleared bit')

  const touched = [
    [1, 2],
    [2, 3]
  ]
  const base = { length: PAGE * 4, tail: PAGE * 4, touched }
  result = await tailResult(PAGE * 4, { 1: full }, base)
  t.alike(result, { tail: PAGE, reads: [2] }, 'adjacent touched ranges share a gap')
  result = await tailResult(PAGE * 4, { 1: full, 2: full }, base)
  t.alike(result, { tail: PAGE * 4, reads: [2, 1] }, 'adjacent ranges stay set')
  const lower = b4a.alloc(4096, 0xff)
  lower[0] = 0xdf
  const gapPages = { 10: full, 11: lower, 1000: b4a.from([0x03]) }
  const length = PAGE * 1000 + 1
  const spans = [
    [10, 12],
    [1000, 1001]
  ]
  const gapPrevious = { length, tail: length, touched: spans }
  result = await tailResult(length + 1, gapPages, gapPrevious)
  t.alike(result, { tail: PAGE * 989 - 4, reads: [1000, 11] }, 'far-separated ranges append')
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
  await t.exception(async () => await snap.deleteSessions(), /Cannot open core tx on snapshot/)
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

async function putLegacyHints(core) {
  const tx = core.db.write({ autoDestroy: true })
  tx.tryPut(keys.hints(core.core.dataPointer), b4a.from('07020304', 'hex'))
  await tx.flush()
}

function createPinnedCore(s, seed, corePointer, dataPointer = corePointer) {
  const key = b4a.alloc(32, seed)
  return s.createCore({ key, discoveryKey: key, core: { corePointer, dataPointer } })
}

test('default tail is seeded, reused and preserved through recovery', async (t) => {
  const s = await create(t)
  t.teardown(() => s.close())
  const explicit = await createPinnedCore(s, 32, 7, 0)
  const page = tailPage([5, 6, 7])
  const tx = explicit.write()
  tx.putBitfieldPage(0, page)
  tx.setHead(tailHead(8))
  tx.setHints({ contiguousLength: 5, remoteContiguousLength: 2, recovering: 0 })
  await tx.flush()
  const before = await getHints(explicit)
  t.is(before.tailContiguousLength, 3, 'explicit pointer holds a positive tail')
  const implicit = await createSeedCore(s, 33)
  t.is(implicit.core.dataPointer, explicit.core.dataPointer, 'implicit creation reuses the pointer')
  t.is(implicit.core.corePointer === explicit.core.corePointer, false, 'pointers stay distinct')
  const infos = await s.getInfos([b4a.alloc(32, 32), b4a.alloc(32, 33)])
  const reused = infos.map((info) => info.hints)
  t.alike(reused, [before, before], 'reuse keeps the hints')
  t.is((await getHead(explicit)).length, 8, 'reuse keeps head')
  t.ok(b4a.equals((await getBitfieldPages(explicit, 1))[0], page), 'reuse keeps page')
  const zero = await getHints(await createSeedCore(s, 21))
  t.is(zero.tailContiguousLength, 0, 'new default tail zero')
  const missing = await createPinnedCore(s, 30, 10)
  t.is(await getHints(missing), null, 'explicit pointer starts unknown')
  await putTail(missing, [0, 1, 2, 3, 4, 5, 6, 7], 8)
  t.alike(await getHints(missing), { ...zero, tailContiguousLength: 8 }, 'first mutation tail')
  await putTail(missing, [0, 1, 2, 4, 5, 6, 7])
  t.alike(await getHints(missing), { ...zero, tailContiguousLength: 4 }, 'later mutation tail')
  const legacy = await createPinnedCore(s, 29, 9)
  await putLegacyHints(legacy)
  await s.setRecovering()
  const kept = await getHints(explicit)
  t.ok(kept.tailContiguousLength === 3 && kept.recovering > 0, 'tail kept through recovering')
  const legacyHints = await getHints(legacy)
  t.is(legacyHints.contiguousLength, 2, 'legacy fields kept')
  t.ok(!('tailContiguousLength' in legacyHints) && legacyHints.recovering > 0, 'legacy unknown')
  await putTail(explicit, [4, 5, 6, 7])
  t.is((await getHints(explicit)).tailContiguousLength, 4, 'later writes derive')
})

test('default tail follows committed state and ordered page changes', async (t) => {
  const s = await create(t)
  t.teardown(() => s.close())
  const core = await createSeedCore(s, 23)
  const tail = async () => (await getHints(core)).tailContiguousLength
  await putTail(core, [5, 6, 7], 8)
  t.is(await tail(), 3, 'suffix')
  await putTail(core, [4, 5, 6, 7])
  t.is(await tail(), 4, 'page extension')
  const baseHints = { contiguousLength: 8, remoteContiguousLength: 0, recovering: 0 }
  let tx = core.write()
  tx.setHints({ ...baseHints, tailContiguousLength: 99 })
  await tx.flush()
  t.is(await tail(), 4, 'supplied stale tail ignored')
  tx = core.write()
  tx.setHints(baseHints)
  await tx.flush()
  t.is(await tail(), 4, 'omitted tail preserved')
  await putTail(core, [4, 5, 7])
  t.is(await tail(), 1, 'sparse clear')
  tx = core.write()
  tx.setHead(tailHead(9))
  await tx.flush()
  t.is(await tail(), 0, 'extended head')
  tx = core.write()
  tx.deleteHead()
  await tx.flush()
  t.is(await tail(), 0, 'deleted head')
  await putTail(core, [0, 1, 2, 3, 4, 5, 6, 7], 8)
  const before = core.db.stats.writeBatches
  tx = core.write()
  tx.putBitfieldPage(0, tailPage([1, 2]))
  tx.deleteBitfieldPageRange(0, -1)
  tx.putBitfieldPage(0, tailPage([0, 1, 2, 3]))
  tx.putBitfieldPage(0, tailPage([2, 3]))
  tx.setHead(tailHead(4))
  tx.setHints({ contiguousLength: 4 })
  await tx.flush()
  t.is(core.db.stats.writeBatches - before, 1, 'page, head and hints share one batch')
  t.ok(b4a.equals((await getBitfieldPages(core, 1))[0], tailPage([2, 3])), 'last put wins')
  t.is(await tail(), 2, 'ordered overlay derives the final page')
})

test('tail reads non-byte typed array bitfield pages as raw bytes', async (t) => {
  const core = await createCore(t)
  const page = new Uint32Array(new ArrayBuffer(4096 + 4), 4, 1024)
  new Uint8Array(page.buffer, page.byteOffset, page.byteLength)[1] = 1
  const tx = core.write()
  tx.putBitfieldPage(0, page)
  tx.setHead(tailHead(9))
  await tx.flush()
  const [stored] = await getBitfieldPages(core, 1)
  const bytes = new Uint8Array(stored.buffer, stored.byteOffset, stored.byteLength)
  t.is(bytes[1], 1, 'stored byte matches input views')
  t.is((await getHints(core)).tailContiguousLength, 1, 'tail counts stored bit')
})
