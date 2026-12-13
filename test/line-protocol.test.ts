import { describe, expect, it } from 'vitest'
import { toLine, toLineProtocol } from './line-protocol.js'

describe('line protocol encoder (test helper)', () => {
  it('writes every field type with exact integers and nanosecond time', () => {
    expect(
      toLine({
        measurement: 'cpu',
        tags: { region: 'us-east', host: 'a' },
        fields: { usage: 0.1 + 0.2, count: 9_007_199_254_740_993n, note: 'hi', ok: false, whole: 3 },
        time: 1_704_240_000_000_000_001n,
      }),
    ).toBe(
      'cpu,host=a,region=us-east usage=0.30000000000000004,count=9007199254740993i,note="hi",ok=false,whole=3 1704240000000000001',
    )
  })

  it('escapes names, tag values and strings', () => {
    expect(
      toLine({
        measurement: 'odd "name", x=1',
        tags: { 'data center': 'eu west,zone=1', empty: '' },
        fields: { 'load "1m"': 1.5, 'a,b=c d': 'say "hi" \\ bye' },
        time: -5n,
      }),
    ).toBe('odd\\ "name"\\,\\ x=1,data\\ center=eu\\ west\\,zone\\=1 load\\ "1m"=1.5,a\\,b\\=c\\ d="say \\"hi\\" \\\\ bye" -5')
  })

  it('rejects points InfluxDB would reject', () => {
    expect(() => toLine({ measurement: 'm', tags: {}, fields: {}, time: 0n })).toThrow(/at least one field/)
    expect(() => toLine({ measurement: 'm', tags: {}, fields: { v: NaN }, time: 0n })).toThrow(/NaN/)
    expect(toLineProtocol([{ measurement: 'm', tags: {}, fields: { v: 1e21 }, time: 1n }])).toBe('m v=1e+21 1\n')
  })
})
