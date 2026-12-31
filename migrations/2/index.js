const View = require('../../lib/view.js')
const { CoreRX, CoreTX, CorestoreRX, CorestoreTX } = require('../../lib/tx.js')

// rewrites the v2 auth, group and heads as the current ones
async function core (core, { version, dryRun = false } = {}) {
  if (dryRun) return // dryRun mode not supported atm

  const { corePointer, dataPointer } = core.core
  const from = core.core.version

  const auth = await CoreRX.getAuth(core.db, core.core)
  if (!auth) return

  const view = new View()
  const rx = new CorestoreRX(core.db, view)
  const coreRx = new CoreRX(core.core, core.db, view, null, null, -1)

  const storeCorePromise = rx.getCore(auth.discoveryKey)
  const sessionsPromise = coreRx.getSessions()
  const groupPromise = coreRx.getGroup()

  rx.tryFlush()
  coreRx.tryFlush()

  const storeCore = await storeCorePromise
  const sessions = (await sessionsPromise) || []
  const group = await groupPromise

  const dataPointers = new Set([dataPointer])
  for (const session of sessions) dataPointers.add(session.dataPointer)

  storeCore.version = version

  const tx = new CorestoreTX(view)
  tx.putCore(auth.discoveryKey, storeCore)

  for (const dataPointer of dataPointers) {
    const head = await CoreRX.getHead(core.db, { dataPointer, version: from })
    const ctx = new CoreTX({ corePointer, dataPointer, version }, core.db, view, tx.changes)

    if (dataPointer === core.core.dataPointer) {
      ctx.setAuth(auth)
      if (group) ctx.setGroup(group)
    }
    if (head) ctx.setHead(head)
  }

  tx.apply()

  await View.flush(view.changes, core.db)

  core.core.version = version
}

module.exports = { core }
