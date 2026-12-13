const PAGE_BITS = 32768

module.exports = { deriveTail }

// Walk the bitfield backwards from the head. `previous` is a certified suffix
// ({ length, tail, touched }) where touched lists rewritten pages as [start, end).
async function deriveTail(length, getPage, previous = null) {
  if (length === 0) return 0

  const start = previous === null ? 0 : previous.length - previous.tail
  const touched = previous === null ? [] : normalize(previous.touched)

  let tail = 0
  let i = length - 1
  let span = touched.length - 1

  while (i >= 0) {
    const pageIndex = Math.floor(i / PAGE_BITS)

    while (span >= 0 && touched[span][0] > pageIndex) span--

    const rewritten = span >= 0 && pageIndex < touched[span][1]

    if (previous !== null && !rewritten) {
      // the old gap is still a gap, so everything above it is the answer
      if (i === start - 1) return tail

      if (i >= start && i < previous.length) {
        // one jump covers every untouched certified page down to the highest rewritten page
        let next = start - 1
        if (span >= 0) {
          const top = touched[span][1] * PAGE_BITS - 1
          if (top > next && top < i) next = top
        }

        tail += i - next
        i = next
        continue
      }
    }

    const bit = i - pageIndex * PAGE_BITS
    const page = await getPage(pageIndex)
    const unset = page === null ? bit : lastUnsetBit(page, bit)

    if (unset === -1) {
      tail += bit + 1
      i = pageIndex * PAGE_BITS - 1
      continue
    }

    return tail + bit - unset
  }

  return tail
}

function lastUnsetBit(page, from) {
  // bits past the buffer, like bits above the head, are padding
  if (from >= page.length * 8) return from

  let byte = from >> 3
  let inv = ~page[byte] & ((1 << ((from & 7) + 1)) - 1)
  if (inv !== 0) return byte * 8 + 31 - Math.clz32(inv)

  byte--

  while (byte >= 3) {
    const start = byte - 3
    const word =
      (page[start] | (page[start + 1] << 8) | (page[start + 2] << 16) | (page[start + 3] << 24)) >>>
      0

    if (word !== 0xffffffff) return start * 8 + 31 - Math.clz32(~word >>> 0)
    byte -= 4
  }

  while (byte >= 0) {
    inv = ~page[byte] & 0xff
    if (inv !== 0) return byte * 8 + 31 - Math.clz32(inv)
    byte--
  }

  return -1
}

// Sorted, merged, copied spans so the walk can jump in one pass and callers' arrays stay untouched
function normalize(touched) {
  if (!touched || touched.length === 0) return []

  const spans = new Array(touched.length)
  for (let i = 0; i < touched.length; i++) spans[i] = [touched[i][0], touched[i][1]]
  spans.sort((a, b) => a[0] - b[0])

  const merged = [spans[0]]

  for (let i = 1; i < spans.length; i++) {
    const span = spans[i]
    const last = merged[merged.length - 1]

    if (span[0] <= last[1]) {
      if (span[1] > last[1]) last[1] = span[1]
    } else {
      merged.push(span)
    }
  }

  return merged
}
