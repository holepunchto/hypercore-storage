const b4a = require('b4a')
const tmp = require('test-tmp')
const Storage = require('../../')

module.exports = {
  createCore,
  createSeedCore,
  create,
  toArray,
  writeBlocks,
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
}

async function createCore(t) {
  const s = await create(t)
  const core = await s.createCore({
    key: b4a.alloc(32),
    discoveryKey: b4a.alloc(32)
  })

  t.teardown(async function () {
    await core.close()
    await s.close()
  })

  return core
}

function createSeedCore(storage, seed) {
  return storage.createCore({ key: b4a.alloc(32, seed), discoveryKey: b4a.alloc(32, seed) })
}

async function create(t) {
  return new Storage(await tmp(t))
}

async function toArray(stream) {
  const all = []
  for await (const data of stream) all.push(data)
  return all
}

async function writeBlocks(core, amount, { start = 0, pre = '' } = {}) {
  const tx = core.write()
  for (let i = start; i < amount + start; i++) {
    const content = b4a.from(`${pre}block${i}`)
    tx.putBlock(i, content)
  }
  await tx.flush()
}

async function readBlocks(core, nr) {
  const rx = core.read()
  const proms = []
  for (let i = 0; i < nr; i++) proms.push(rx.getBlock(i))
  rx.tryFlush()
  return await Promise.all(proms)
}

async function readTreeNodes(core, nr) {
  const rx = core.read()
  const proms = []
  for (let i = 0; i < nr; i++) proms.push(rx.getTreeNode(i))
  rx.tryFlush()
  return await Promise.all(proms)
}

async function getAuth(core) {
  const rx = core.read()
  const p = rx.getAuth()
  rx.tryFlush()
  return await p
}

async function getGroup(core) {
  const rx = core.read()
  const p = rx.getGroup()
  rx.tryFlush()
  return await p
}

async function getHead(core) {
  const rx = core.read()
  const p = rx.getHead()
  rx.tryFlush()
  return await p
}

async function getDependency(core) {
  const rx = core.read()
  const p = rx.getDependency()
  rx.tryFlush()
  return await p
}

async function getHints(core) {
  const rx = core.read()
  const p = rx.getHints()
  rx.tryFlush()
  return await p
}

function tailPage(bits) {
  const page = b4a.alloc(4096)
  for (const bit of bits) page[bit >> 3] |= 1 << (bit & 7)
  return page
}

function tailHead(length) {
  return { fork: 0, length, rootHash: b4a.alloc(32), signature: null }
}

async function putTail(core, bits, length) {
  const tx = core.write()
  tx.putBitfieldPage(0, tailPage(bits))
  if (length !== undefined) tx.setHead(tailHead(length))
  await tx.flush()
}

function interceptBatchFlush(db, onFlush) {
  const write = db.write.bind(db)
  db.write = (opts) => {
    const batch = write(opts)
    const flush = batch.flush.bind(batch)
    const destroy = batch.destroy.bind(batch)
    const cleanup = () => {
      delete batch.flush
      delete batch.destroy
    }
    batch.flush = () => {
      cleanup()
      return onFlush(batch, flush)
    }
    batch.destroy = () => {
      cleanup()
      return destroy()
    }
    return batch
  }
  return () => {
    db.write = write
  }
}

async function getUserData(core, key) {
  const rx = core.read()
  const p = rx.getUserData(key)
  rx.tryFlush()
  return await p
}

async function getBitfieldPages(core, nr) {
  const rx = core.read()
  const proms = []
  for (let i = 0; i < nr; i++) proms.push(rx.getBitfieldPage(i))
  rx.tryFlush()
  return await Promise.all(proms)
}
