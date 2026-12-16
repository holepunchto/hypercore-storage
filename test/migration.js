const test = require('brittle')
const b4a = require('b4a')
const path = require('path')
const fs = require('fs/promises')
const os = require('os')
const HypercoreStorage = require('../index.js')
const HypercoreStorage2 = require('hypercore-storage-2.9.0')
const { CorestoreRX } = require('../lib/tx.js')
const View = require('../lib/view.js')
const { readBlocks, getBitfieldPages } = require('./helpers')

const skip = os.platform() !== 'darwin' // fixture was generated on darwin/macos

test('migrate v2 -> v3 - core migration (macos)', { skip }, async (t) => {
  const fixturePath = path.join(__dirname, './fixtures/2.9.0-darwin')
  const dir = await t.tmp()
  await fs.cp(fixturePath, dir, { recursive: true })

  const storage = new HypercoreStorage(dir, { allowBackup: true }, null)
  const EMPTY = new View()

  const discoveryKey = b4a.alloc(32)

  {
    // Core entry before
    // v2.9.0 fixture was generated with version = 1
    const rx2 = new CorestoreRX(storage.db, EMPTY)
    const corePromise = rx2.getCore(discoveryKey)

    rx2.tryFlush()
    const core = await corePromise
    t.is(core.version, 1, 'core entry starts version 1')
  }

  t.is(await storage.hasCore(discoveryKey), true)
  const c = await storage.resumeCore(b4a.alloc(32))
  t.ok(c, 'got core')

  {
    const rx = c.read()

    // v2.9.0 fixture was generated with head for dkey b4a.alloc(32) with:
    // {
    //   fork: 3,
    //   length: 2,
    //   rootHash: b4a.alloc(32),
    //   signature: null
    // }
    // So no timestamp

    const headPromise = rx.getHead()
    rx.tryFlush()

    const head = await headPromise
    t.is(head.timestamp, 0, 'timestamp default set')
    t.is(head.fork, 3, 'got fork')
    t.is(head.length, 2, 'got length')
    t.alike(head.rootHash, b4a.alloc(32), 'got rootHash')
    t.is(head.signature, null, 'got signature')

    // Core entry
    // v2.9.0 fixture was generated with version = 1
    const rx2 = new CorestoreRX(storage.db, EMPTY)
    const corePromise = rx2.getCore(discoveryKey)

    rx2.tryFlush()
    const core = await corePromise
    t.is(core.version, 2, 'core entry upgraded to version 2')
  }

  await c.close()
  await storage.close()
})

// corestore 6.18.4 + hypercore 10.38.2, two cores of 64 blocks, LOCAL has its key pair, REPLICA does not
const FIXTURE = path.join(__dirname, './fixtures/corestore-6.18.4')
const LOCAL = '61a2252734b368d2037fc0262bf661706591f9deb2236ab2103ed7f553b9a039'
const REPLICA = '9e6b3608b9afa28c66c80d4220e0f44b0eaef0d60d11d231176c42353107f050'

test('migrate hypercore 10 replica with a missing tree node', async (t) => {
  const storage = await setupMissingNode(t, REPLICA)
  const core = await storage.resumeCore(b4a.from(REPLICA, 'hex'))

  // block 41 needs the leaf of block 40 for its offset
  const expected = []
  for (let i = 0; i < 64; i++) {
    expected.push(i === 40 || i === 41 ? null : b4a.from('block-' + i + '-' + 'x'.repeat(i % 13)))
  }

  t.alike(await readBlocks(core, 64), expected, 'unreadable blocks dropped')

  const [page] = await getBitfieldPages(core, 1)
  const bits = []
  for (let i = 0; i < 64; i++) bits.push((page[i >>> 3] & (1 << (i & 7))) !== 0)
  t.alike(
    bits,
    expected.map((b) => b !== null),
    'their bits are unset'
  )

  await core.close()
})

test('migrate hypercore 10 writable core with a missing tree node', async (t) => {
  const storage = await setupMissingNode(t, LOCAL)

  await t.exception(
    storage.resumeCore(b4a.from(LOCAL, 'hex')),
    /Cannot migrate block 40 of writable core/
  )
})

async function setupMissingNode(t, dk) {
  const dir = await t.tmp()
  await fs.cp(FIXTURE, dir, { recursive: true })

  // zero the leaf of block 40, its bit stays set
  const tree = path.join(dir, 'cores', dk.slice(0, 2), dk.slice(2, 4), dk, 'tree')
  const nodes = await fs.readFile(tree)
  await fs.writeFile(tree, nodes.fill(0, 80 * 40, 81 * 40))

  // store level step on 2.x, as devices ran it (3.x fails there, #126)
  const old = new HypercoreStorage2(dir, { allowBackup: true })
  await old.ready()
  await old.close()

  const storage = new HypercoreStorage(dir, { allowBackup: true })
  t.teardown(() => storage.close())
  return storage
}
