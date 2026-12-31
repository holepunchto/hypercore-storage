const c = require('compact-encoding')

function headLegacyMap(m) {
  return {
    version: 2, // version bumped from 1
    cores: m.allocated.cores,
    datas: m.allocated.datas,
    groups: 0,
    seed: m.seed,
    defaultDiscoveryKey: m.defaultDiscoveryKey
  }
}

const signerV0 = {
  preencode(state, s) {
    state.end++ // signature
    c.fixed32.preencode(state, s.namespace)
    c.fixed32.preencode(state, s.publicKey)
  },
  encode(state, s) {
    if (s.signature !== 'ed25519') throw new Error('Unknown signature: ' + s.signature)
    c.uint.encode(state, 0)
    c.fixed32.encode(state, s.namespace)
    c.fixed32.encode(state, s.publicKey)
  },
  decode(state) {
    if (c.uint.decode(state) !== 0) throw new Error('Unknown signature id')
    return {
      signature: 'ed25519',
      namespace: c.fixed32.decode(state),
      publicKey: c.fixed32.decode(state)
    }
  }
}

const signerArrayV0 = c.array(signerV0)

// the hypercore v0 manifest, a union so it cannot be a struct
const manifestV0 = {
  preencode(state, m) {
    state.end += 2 // hash + type

    if (m.prologue && m.signers.length === 0) {
      c.fixed32.preencode(state, m.prologue.hash)
      return
    }

    if (m.quorum === 1 && m.signers.length === 1 && !m.allowPatch) {
      signerV0.preencode(state, m.signers[0])
      return
    }

    state.end++ // flags
    c.uint.preencode(state, m.quorum)
    signerArrayV0.preencode(state, m.signers)
  },
  encode(state, m) {
    if (m.hash !== 'blake2b') throw new Error('Unknown hash: ' + m.hash)
    c.uint.encode(state, 0)

    if (m.prologue && m.signers.length === 0) {
      c.uint.encode(state, 0)
      c.fixed32.encode(state, m.prologue.hash)
      return
    }

    if (m.quorum === 1 && m.signers.length === 1 && !m.allowPatch) {
      c.uint.encode(state, 1)
      signerV0.encode(state, m.signers[0])
      return
    }

    c.uint.encode(state, 2)
    c.uint.encode(state, m.allowPatch ? 1 : 0)
    c.uint.encode(state, m.quorum)
    signerArrayV0.encode(state, m.signers)
  },
  decode(state) {
    if (c.uint.decode(state) !== 0) throw new Error('Unknown hash id')

    const type = c.uint.decode(state)
    if (type > 2) throw new Error('Unknown type: ' + type)

    const manifest = {
      version: 0,
      hash: 'blake2b',
      quorum: 1,
      allowPatch: false,
      signers: [],
      prologue: null,
      linked: null,
      userData: null
    }

    if (type === 0) {
      manifest.quorum = 0
      manifest.prologue = { hash: c.fixed32.decode(state), length: 0, namespace: null }
    } else if (type === 1) {
      manifest.signers.push(signerV0.decode(state))
    } else {
      manifest.allowPatch = (c.uint.decode(state) & 1) !== 0
      manifest.quorum = c.uint.decode(state)
      manifest.signers = signerArrayV0.decode(state)
    }

    return manifest
  }
}

module.exports = {
  headLegacyMap,
  manifestV0
}
