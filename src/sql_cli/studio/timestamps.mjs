const digits = { timestamp_s: 0, timestamp_ms: 3, timestamp_us: 6, timestamp_ns: 9 }
const two = (n) => String(n).padStart(2, '0')

// Map a horizontal drag to the current time domain. Keep absolute timestamps
// in integer ticks, including across successive zooms on nanosecond data.
export function selectedRange({ left, right, first, last }, start, end) {
  const width = right - left
  const pixel = (x) => Math.max(0, Math.min(width, x - left))
  const a = pixel(Math.min(start, end))
  const b = pixel(Math.max(start, end))
  if (b - a < 4 || last <= first) return null
  // Canvas bounds can fall between CSS pixels on high-DPI displays.
  const subpixels = (x) => BigInt(Math.round(x * 1024))
  const total = subpixels(width)
  const tick = (x) => first + ((last - first) * subpixels(x) + total / 2n) / total
  const low = tick(a)
  const high = tick(b)
  return low < high && (low > first || high < last) ? [low, high] : null
}

// Date only supports milliseconds. Split off the fractional seconds before
// converting to Number so adjacent nanosecond samples stay distinct.
export function formatTimestamp(value, unit, mode = 'utc', withZone = false) {
  const places = digits[unit]
  if (!Number.isInteger(places) || value == null) return value
  if (mode === 'raw') return String(value)
  if (typeof value === 'number' ? !Number.isSafeInteger(value) : !/^-?\d+$/.test(value)) return value
  const ticks = BigInt(value)
  const scale = 10n ** BigInt(places)
  const fraction = ((ticks % scale) + scale) % scale
  const date = new Date(Number((ticks - fraction) / scale) * 1000)
  if (!Number.isFinite(date.getTime())) return value
  // Use the offset at the sample, including daylight saving transitions.
  const offset = mode === 'local' ? -date.getTimezoneOffset() : 0
  if (offset) date.setTime(date.getTime() + offset * 60000)
  if (!Number.isFinite(date.getTime())) return value
  let text = date.toISOString().slice(0, -5).replace('T', ' ')
  if (fraction) text += '.' + String(fraction).padStart(places, '0').replace(/0+$/, '')
  if (withZone) {
    text += ' UTC'
    if (offset) {
      const minutes = Math.abs(offset)
      text += (offset < 0 ? '-' : '+') + two(Math.floor(minutes / 60)) + ':' + two(minutes % 60)
    }
  }
  return text
}

// Interpolate labels in integer ticks so the first and last labels match
// the original samples even when their timestamps exceed Number precision.
export function timeAxis(first, last, unit, mode) {
  const start = BigInt(first)
  const span = BigInt(last) - start
  const range = Number(span) / 10 ** digits[unit]
  return (i, intervals) => {
    const tick = intervals ? start + (span * BigInt(i)) / BigInt(intervals) : start
    const text = formatTimestamp(String(tick), unit, mode)
    if (mode === 'raw' || !text.includes(' ')) return text
    const [day, time] = text.split(' ')
    if (range >= 86400) {
      const date = day.slice(-5)
      return range < 86400 * intervals ? date + ' ' + time.slice(0, 5) : date
    }
    if (range >= 3600) return time.slice(0, 5)
    if (range >= 60) return time.slice(0, 8)
    return time
  }
}
