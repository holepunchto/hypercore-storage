const c = require('compact-encoding')
const b4a = require('b4a')

const schema = require('../encoding/spec/hyperschema')

const CORE_HINTS = schema.getEncoding('@core/hints')

module.exports = { encode, decode, resolveHints }

function encode(hints, includeTail = true) {
  const m = {
    contiguousLength: hints.contiguousLength,
    remoteContiguousLength: hints.remoteContiguousLength,
    recovering: hints.recovering
  }
  const tail = includeTail ? hints.tailContiguousLength : undefined
  if (typeof tail === 'number') m.tailContiguousLength = { value: tail }
  return c.encode(CORE_HINTS, m)
}

function decode(buffer) {
  if (buffer === null) return null
  const hints = c.decode(CORE_HINTS, buffer)
  if (hints.tailContiguousLength === null) delete hints.tailContiguousLength
  else hints.tailContiguousLength = hints.tailContiguousLength.value
  return hints
}

function resolveHints(committedHints, committedBuffer, staged, tail) {
  let hints
  if (staged !== null) hints = decode(staged)
  else if (committedHints !== null) hints = committedHints
  else hints = { contiguousLength: 0, remoteContiguousLength: 0, recovering: 0 }

  if (tail === undefined) delete hints.tailContiguousLength
  else hints.tailContiguousLength = tail

  const buffer = encode(hints)
  return committedBuffer !== null && b4a.equals(buffer, committedBuffer) ? null : buffer
}
