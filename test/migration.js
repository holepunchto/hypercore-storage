const test = require('brittle')
const b4a = require('b4a')
const path = require('path')
const fs = require('fs/promises')
const os = require('os')
const HypercoreStorage = require('../index.js')
const c = require('compact-encoding')
const schema = require('../encoding/spec/hyperschema')
const { core: keys } = require('../lib/keys.js')
const { CorestoreRX, CorestoreTX } = require('../lib/tx.js')
const View = require('../lib/view.js')

const CORE_AUTH = schema.getEncoding('@core/auth')
const CORE_AUTH_V2 = schema.getEncoding('@core/auth/v2')
const CORE_GROUP = schema.getEncoding('@core/group')
const CORE_GROUP_V2 = schema.getEncoding('@core/group/v2')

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
    t.is(core.version, 3, 'core entry upgraded to version 3')
  }

  await c.close()
  await storage.close()
})

test('migrate v2 -> v3 - manifest is stored tagged', async (t) => {
  const dir = await t.tmp()
  const EMPTY = new View()

  const key = b4a.alloc(32, 1)
  const discoveryKey = b4a.alloc(32, 2)
  const manifest = {
    version: 1,
    hash: 'blake2b',
    quorum: 1,
    allowPatch: false,
    signers: [
      {
        signature: 'ed25519',
        namespace: b4a.alloc(32, 3),
        publicKey: b4a.alloc(32, 4)
      }
    ],
    prologue: null,
    linked: null,
    userData: null
  }

  const keyPair = { publicKey: b4a.alloc(32, 4), secretKey: b4a.alloc(64, 5) }
  const tagged = { algorithm: 1, ...keyPair }
  const group = { key: b4a.alloc(32, 6), pointer: 0 }

  {
    const storage = new HypercoreStorage(dir)
    const core = await storage.createCore({ key, discoveryKey, manifest })
    const authKey = keys.auth(core.core.corePointer)

    const view = new View()
    const rx = new CorestoreRX(storage.db, view)
    const corePromise = rx.getCore(discoveryKey)
    rx.tryFlush()

    const record = await corePromise
    record.version = 2

    const tx = new CorestoreTX(view)
    tx.putCore(discoveryKey, record)
    tx.apply()

    // how version 2 stored the auth
    const auth = { key, discoveryKey, manifest, keyPair, encryptionKey: null }
    view.changes.push([authKey, c.encode(CORE_AUTH_V2, auth), null])
    view.changes.push([keys.group(core.core.corePointer), c.encode(CORE_GROUP_V2, group), null])

    await View.flush(view.changes, storage.db)

    await core.close()
    await storage.close()
  }

  {
    // older versions refuse a store that has head version 3, so put it back to 2
    const storage = new HypercoreStorage(dir)
    await storage.ready()

    const view = new View()
    const rx = new CorestoreRX(storage.db, view)
    const headPromise = rx.getHead()
    rx.tryFlush()

    const head = await headPromise
    head.version = 2

    const tx = new CorestoreTX(view)
    tx.setHead(head)
    tx.apply()

    await View.flush(view.changes, storage.db)
    await storage.close()
  }

  const storage = new HypercoreStorage(dir)

  {
    const auth = await storage.getAuth(discoveryKey)

    t.alike(auth.manifest, manifest, 'manifest is readable before migrating')
    t.alike(auth.keyPair, tagged, 'key pair is tagged before migrating')
  }

  const core = await storage.resumeCore(discoveryKey)

  {
    const rx = new CorestoreRX(storage.db, EMPTY)
    const corePromise = rx.getCore(discoveryKey)
    rx.tryFlush()

    t.is((await corePromise).version, 3, 'core entry upgraded to version 3')
  }

  {
    const stored = c.decode(CORE_AUTH, await storage.db.get(keys.auth(core.core.corePointer)))

    t.alike(stored.manifest, manifest)
    t.alike(stored.keyPair, tagged)

    const storedGroup = await storage.db.get(keys.group(core.core.corePointer))
    t.alike(c.decode(CORE_GROUP, storedGroup), group)
    t.is(storedGroup.byteLength, 33)
  }

  t.alike((await storage.getAuth(discoveryKey)).manifest, manifest)

  {
    const rx = new CorestoreRX(storage.db, EMPTY)
    const headPromise = rx.getHead()
    rx.tryFlush()

    t.is((await headPromise).version, 3, 'store head upgraded to version 3')
  }

  await core.close()
  await storage.close()
})
