const c = require('compact-encoding')
const b4a = require('b4a')

const schema = require('../encoding/spec/hyperschema')

const CORE_HINTS = schema.getEncoding('@core/hints')

module.exports = { encode, decode, resolveHints }

// Read the fields off the caller's object so inherited getters keep their receiver,
// and write the wrapped tail beside them so a frozen zero is not dropped
function encode(hints) {
  const m = {
    contiguousLength: hints.contiguousLength,
    remoteContiguousLength: hints.remoteContiguousLength,
    recovering: hints.recovering
  }

  if (typeof hints.tailContiguousLength === 'number') {
    m.tailContiguousLength = { value: hints.tailContiguousLength }
  }

  return c.encode(CORE_HINTS, m)
}

function decode(buffer) {
  if (buffer === null) return null

  const hints = c.decode(CORE_HINTS, buffer)
  const tail = hints.tailContiguousLength
  if (tail === null) delete hints.tailContiguousLength
  else hints.tailContiguousLength = tail.value
  return hints
}

// Private resolution rule: (committed hints, committed bytes, last surviving staged
// hints or none, authoritative number or absence) -> final hints bytes or no put.
// Non-tail fields come from the staged write, otherwise from current storage. The final
// bytes are compared with the raw committed record, so identical effective hints
// (including a stale supplied tail normalized to the live value) are not rewritten,
// while creation, after-clear, absent-record and real prefix/recovering edits are.
function resolveHints(committedHints, committedBuffer, staged, tail) {
  const hints =
    staged !== null
      ? decode(staged)
      : committedHints === null
        ? { contiguousLength: 0, remoteContiguousLength: 0, recovering: 0 }
        : committedHints

  if (hints.tailContiguousLength !== tail) {
    if (tail === undefined) delete hints.tailContiguousLength
    else hints.tailContiguousLength = tail
  }

  const buffer = encode(hints)
  return committedBuffer !== null && b4a.equals(buffer, committedBuffer) ? null : buffer
}
