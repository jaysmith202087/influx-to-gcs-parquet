/**
 * Line protocol encoder used by the tests to load points into a real
 * InfluxDB 1.x. Values stay exact: integers are bigint, times are bigint ns.
 */

export interface LpPoint {
  measurement: string
  tags: Record<string, string>
  /** number = float field, bigint = integer field. */
  fields: Record<string, number | bigint | string | boolean>
  /** Nanoseconds since the epoch. */
  time: bigint
}

const escapeMeasurement = (s: string) => s.replace(/[, ]/g, '\\$&')
const escapeKey = (s: string) => s.replace(/[,= ]/g, '\\$&')
const escapeString = (s: string) => s.replace(/["\\]/g, '\\$&')

function fieldValue(value: number | bigint | string | boolean): string {
  switch (typeof value) {
    case 'bigint':
      return `${value}i`
    case 'number':
      if (!Number.isFinite(value)) throw new Error('InfluxDB cannot store NaN or Infinity')
      return String(value)
    case 'boolean':
      return value ? 'true' : 'false'
    default:
      return `"${escapeString(value)}"`
  }
}

export function toLine(point: LpPoint): string {
  const fields = Object.entries(point.fields)
  if (fields.length === 0) throw new Error('a point needs at least one field')
  // InfluxDB drops tags with empty values; sorted keys are the canonical form.
  const tags = Object.entries(point.tags)
    .filter(([, v]) => v !== '')
    .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))
    .map(([k, v]) => `,${escapeKey(k)}=${escapeKey(v)}`)
    .join('')
  const fieldSet = fields.map(([k, v]) => `${escapeKey(k)}=${fieldValue(v)}`).join(',')
  return `${escapeMeasurement(point.measurement)}${tags} ${fieldSet} ${point.time}`
}

export function toLineProtocol(points: Iterable<LpPoint>): string {
  let out = ''
  for (const p of points) out += toLine(p) + '\n'
  return out
}
