const path = require('path')
const Hyperschema = require('hyperschema')
const { ALGORITHMS } = require('cryptotag')
const cryptotag = require('cryptotag/build')

const SPEC = path.resolve('./encoding/spec/hyperschema')

const schema = Hyperschema.from(SPEC)
const corestore = schema.namespace('corestore')

corestore.require(path.resolve('./encoding/external.js'))

corestore.register({
  name: 'allocated',
  compact: true,
  fields: [
    {
      name: 'cores',
      type: 'uint',
      required: true
    },
    {
      name: 'datas',
      type: 'uint',
      required: true
    }
  ]
})

corestore.register({
  name: 'head/v1',
  fields: [
    {
      name: 'allocated',
      type: '@corestore/allocated'
    },
    {
      name: 'seed',
      type: 'fixed32'
    },
    {
      name: 'defaultDiscoveryKey',
      type: 'fixed32'
    }
  ]
})

corestore.register({
  name: 'head/v2',
  fields: [
    {
      name: 'cores',
      type: 'uint',
      required: true
    },
    {
      name: 'datas',
      type: 'uint',
      required: true
    },
    {
      name: 'groups',
      type: 'uint',
      required: true
    },
    {
      name: 'seed',
      type: 'fixed32'
    },
    {
      name: 'defaultDiscoveryKey',
      type: 'fixed32'
    }
  ]
})

corestore.register({
  name: 'head',
  versions: [
    {
      version: 1,
      type: '@corestore/head/v1',
      map: 'headLegacyMap'
    },
    {
      version: 3,
      type: '@corestore/head/v2'
    }
  ]
})

corestore.register({
  name: 'alias',
  compact: true,
  fields: [
    {
      name: 'name',
      type: 'string',
      required: true
    },
    {
      name: 'namespace',
      type: 'fixed32',
      required: true
    }
  ]
})

corestore.register({
  name: 'core',
  fields: [
    {
      name: 'version',
      type: 'uint',
      required: true
    },
    {
      name: 'corePointer',
      type: 'uint',
      required: true
    },
    {
      name: 'dataPointer',
      type: 'uint',
      required: true
    },
    {
      name: 'alias',
      type: '@corestore/alias'
    }
  ]
})

cryptotag.schema(schema)

const core = schema.namespace('core')

core.require(path.resolve('./encoding/external.js'))

core.register({
  name: 'hashes',
  offset: 0,
  strings: true,
  strict: true,
  enum: ['blake2b']
})

core.register({
  name: 'signatures',
  offset: 0,
  strings: true,
  strict: true,
  enum: ['ed25519']
})

core.register({
  name: 'tree-node',
  compact: true,
  fields: [
    {
      name: 'index',
      type: 'uint',
      required: true
    },
    {
      name: 'size',
      type: 'uint',
      required: true
    },
    {
      name: 'hash',
      type: 'fixed32',
      required: true
    }
  ]
})

core.register({
  name: 'algorithm',
  offset: 1,
  strings: true,
  strict: true,
  enum: Object.keys(ALGORITHMS)
})

core.register({
  name: 'signer/v3',
  compact: true,
  fields: [
    {
      name: 'signature',
      type: '@core/signatures',
      required: true
    },
    {
      name: 'namespace',
      type: 'fixed32',
      required: true
    },
    {
      name: 'publicKey',
      type: 'fixed32',
      required: true
    }
  ]
})

core.register({
  name: 'signer/v4',
  compact: true,
  fields: [
    {
      name: 'signature',
      type: '@core/algorithm',
      required: true
    },
    {
      name: 'publicKey',
      type: 'buffer',
      required: true
    },
    {
      name: 'namespace',
      type: 'fixed32',
      required: true
    }
  ]
})

core.register({
  name: 'prologue/v3',
  compact: true,
  fields: [
    {
      name: 'hash',
      type: 'fixed32',
      required: true
    },
    {
      name: 'length',
      type: 'uint',
      required: true
    },
    {
      name: 'namespace',
      type: 'fixed32',
      constant: null
    }
  ]
})

core.register({
  name: 'prologue',
  compact: true,
  fields: [
    {
      name: 'hash',
      type: 'fixed32',
      required: true
    },
    {
      name: 'length',
      type: 'uint',
      required: true
    },
    {
      name: 'namespace',
      type: 'fixed32'
    }
  ]
})

core.register({
  name: 'auth/v2/manifest',
  flagsPosition: 1, // compat
  fields: [
    {
      name: 'version',
      type: 'uint',
      required: true
    },
    {
      name: 'hash',
      type: '@core/hashes',
      required: true
    },
    {
      name: 'quorum',
      type: 'uint',
      required: true
    },
    {
      name: 'allowPatch',
      type: 'bool'
    },
    {
      name: 'signers',
      type: '@core/signer/v3',
      array: true,
      required: true
    },
    {
      name: 'prologue',
      type: '@core/prologue/v3'
    },
    {
      name: 'linked',
      type: 'fixed32',
      array: true
    },
    {
      name: 'userData',
      type: 'buffer'
    }
  ]
})

core.register({
  name: 'manifest/v3',
  compact: true,
  flagsPosition: 0, // same layout as the hypercore manifest
  fields: [
    {
      name: 'hash',
      type: '@core/hashes',
      required: true
    },
    {
      name: 'quorum',
      type: 'uint',
      required: true
    },
    {
      name: 'allowPatch',
      type: 'bool'
    },
    {
      name: 'signers',
      type: '@core/signer/v3',
      array: true,
      required: true
    },
    {
      name: 'prologue',
      type: '@core/prologue/v3'
    },
    {
      name: 'linked',
      type: 'fixed32',
      array: true
    },
    {
      name: 'userData',
      type: 'buffer'
    }
  ]
})

core.register({
  name: 'manifest/v0',
  external: 'manifestV0'
})

core.register({
  name: 'manifest',
  versions: [
    {
      version: 0,
      type: '@core/manifest/v0'
    },
    {
      version: 3, // also versions 1 and 2
      type: '@core/manifest/v3'
    },
    {
      version: 4,
      type: '@core/manifest/v4'
    }
  ]
})

core.register({
  name: 'manifest/v4',
  compact: true,
  fields: [
    {
      name: 'hash',
      type: '@core/algorithm',
      required: true
    },
    {
      name: 'quorum',
      type: 'uint',
      required: true
    },
    {
      name: 'signers',
      type: '@core/signer/v4',
      array: true,
      required: true
    },
    {
      name: 'allowPatch',
      type: 'bool'
    },
    {
      name: 'prologue',
      type: '@core/prologue',
      inline: true
    },
    {
      name: 'linked',
      type: 'fixed32',
      array: true
    },
    {
      name: 'userData',
      type: 'buffer'
    }
  ]
})

core.register({
  name: 'keyPair/v2',
  compact: true,
  fields: [
    {
      name: 'publicKey',
      type: 'buffer',
      required: true
    },
    {
      name: 'secretKey',
      type: 'optionalBuffer',
      required: true
    }
  ]
})

core.register({
  name: 'group/v2',
  fields: [
    {
      name: 'key',
      type: 'fixed32'
    },
    {
      name: 'pointer',
      type: 'uint'
    }
  ]
})

core.register({
  name: 'group',
  compact: true,
  fields: [
    {
      name: 'key',
      type: 'fixed32',
      required: true
    },
    {
      name: 'pointer',
      type: 'uint',
      required: true
    }
  ]
})

core.register({
  name: 'auth/v2',
  fields: [
    {
      name: 'key',
      type: 'fixed32',
      required: true
    },
    {
      name: 'discoveryKey',
      type: 'fixed32',
      required: true
    },
    {
      name: 'manifest',
      type: '@core/auth/v2/manifest'
    },
    {
      name: 'keyPair',
      type: '@core/keyPair/v2'
    },
    {
      name: 'encryptionKey',
      type: 'buffer'
    }
  ]
})

core.register({
  name: 'auth',
  fields: [
    {
      name: 'key',
      type: 'fixed32',
      required: true
    },
    {
      name: 'discoveryKey',
      type: 'fixed32',
      required: true
    },
    {
      name: 'manifest',
      type: '@core/manifest'
    },
    {
      name: 'keyPair',
      type: '@cryptotag/key-pair'
    },
    {
      name: 'encryptionKey',
      type: 'buffer'
    }
  ]
})

core.register({
  name: 'head/v2',
  fields: [
    {
      name: 'fork',
      type: 'uint',
      required: true
    },
    {
      name: 'length',
      type: 'uint',
      required: true
    },
    {
      name: 'rootHash',
      type: 'fixed32',
      required: true
    },
    {
      name: 'signature',
      type: 'optionalBuffer',
      required: true
    },
    {
      name: 'timestamp',
      type: 'uint64'
    }
  ]
})

core.register({
  name: 'head',
  fields: [
    {
      name: 'fork',
      type: 'uint',
      required: true
    },
    {
      name: 'length',
      type: 'uint',
      required: true
    },
    {
      name: 'rootHash',
      type: 'fixed32',
      required: true
    },
    {
      name: 'signature',
      type: 'buffer'
    },
    {
      name: 'timestamp',
      type: 'uint64'
    }
  ]
})

core.register({
  name: 'hints',
  fields: [
    {
      name: 'contiguousLength',
      type: 'uint'
    },
    {
      name: 'remoteContiguousLength',
      type: 'uint'
    },
    {
      name: 'recovering',
      type: 'uint'
    },
    {
      name: 'tailContiguousLength',
      type: 'uint'
    }
  ]
})

core.register({
  name: 'session',
  compact: true,
  fields: [
    {
      name: 'name',
      type: 'string',
      required: true
    },
    {
      name: 'dataPointer',
      type: 'uint',
      required: true
    }
  ]
})

core.register({
  name: 'sessions',
  type: '@core/session',
  array: true
})

core.register({
  name: 'dependency',
  compact: true,
  fields: [
    {
      name: 'dataPointer',
      type: 'uint',
      required: true
    },
    {
      name: 'length',
      type: 'uint',
      required: true
    }
  ]
})

Hyperschema.toDisk(schema, SPEC)
