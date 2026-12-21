const Encoder = require('./encoder')
const Decoder = require('./decoder')
const { KafkaJSDecodeError, KafkaJSInvalidVarIntError } = require('../errors')

const decoderFor = encoder => new Decoder(encoder.buffer)

describe('Protocol > Decoder > untrusted lengths and counts', () => {
  describe('negative lengths', () => {
    test.each([-1, -2, -5, -2147483648])('readBytes returns null for length %d', length => {
      const decoder = new Decoder(Buffer.from([0, 0, 0, 0, 0, 0, 0, 0]))
      decoder.buffer.writeInt32BE(length, 0)

      expect(decoder.readBytes()).toBeNull()
      expect(decoder.offset).toBe(4)
    })

    test.each([-1, -2, -32768])('readString returns null for length %d', length => {
      const decoder = new Decoder(Buffer.from([0, 0, 0, 0]))
      decoder.buffer.writeInt16BE(length, 0)

      expect(decoder.readString()).toBeNull()
      expect(decoder.offset).toBe(2)
    })

    test.each([-1, -2, -1000])(
      'readVarIntBytes never moves the offset back for length %d',
      length => {
        const decoder = decoderFor(new Encoder().writeVarInt(length).writeVarInt(7))
        const encodedLength = decoder.buffer.length - 1

        expect(decoder.readVarIntBytes()).toBeNull()
        expect(decoder.offset).toBe(encodedLength)
        expect(decoder.readVarInt()).toBe(7)
      }
    )

    test.each([-1, -2, -1000])(
      'readVarIntString never moves the offset back for length %d',
      length => {
        const decoder = decoderFor(new Encoder().writeVarInt(length))

        expect(decoder.readVarIntString()).toBeNull()
        expect(decoder.offset).toBe(decoder.buffer.length)
      }
    )

    test('slice and forward reject negative sizes', () => {
      const decoder = new Decoder(Buffer.alloc(16))
      decoder.forward(8)

      expect(() => decoder.slice(-4)).toThrow(KafkaJSDecodeError)
      expect(() => decoder.forward(-4)).toThrow(KafkaJSDecodeError)
      expect(decoder.offset).toBe(8)
    })

    test('forward still allows moving past the end for partial tail data', () => {
      const decoder = new Decoder(Buffer.alloc(4))

      expect(() => decoder.forward(10)).not.toThrow()
      expect(decoder.canReadBytes(1)).toBe(false)
    })
  })

  describe('lengths larger than the remaining bytes', () => {
    test('readBytes throws', () => {
      const decoder = decoderFor(new Encoder().writeInt32(100).writeBuffer(Buffer.alloc(3)))

      expect(() => decoder.readBytes()).toThrow(KafkaJSDecodeError)
    })

    test('readBytes with an explicit length throws', () => {
      const decoder = new Decoder(Buffer.alloc(3))

      expect(() => decoder.readBytes(4)).toThrow(KafkaJSDecodeError)
    })

    test.each([-1, -5])(
      'readBytes with an explicit length of %d throws instead of returning null',
      length => {
        const decoder = new Decoder(Buffer.alloc(8))

        expect(() => decoder.readBytes(length)).toThrow(KafkaJSDecodeError)
        expect(decoder.offset).toBe(0)
      }
    )

    test('readBytes accepts a length matching the remaining bytes', () => {
      const decoder = decoderFor(new Encoder().writeBytes(Buffer.from('abc')))

      expect(decoder.readBytes()).toEqual(Buffer.from('abc'))
    })

    test('readString throws', () => {
      const decoder = new Decoder(Buffer.from([0x7f, 0xff, 0x61]))

      expect(() => decoder.readString()).toThrow(KafkaJSDecodeError)
    })

    test('readVarIntBytes throws', () => {
      const decoder = decoderFor(new Encoder().writeVarInt(50).writeBuffer(Buffer.alloc(2)))

      expect(() => decoder.readVarIntBytes()).toThrow(KafkaJSDecodeError)
    })

    test('readVarIntString throws', () => {
      const decoder = decoderFor(new Encoder().writeVarInt(50).writeBuffer(Buffer.alloc(2)))

      expect(() => decoder.readVarIntString()).toThrow(KafkaJSDecodeError)
    })

    test('readUVarIntString throws', () => {
      const decoder = decoderFor(new Encoder().writeUVarInt(50).writeBuffer(Buffer.alloc(2)))

      expect(() => decoder.readUVarIntString()).toThrow(KafkaJSDecodeError)
    })

    test('readUVarIntBytes throws', () => {
      const decoder = decoderFor(new Encoder().writeUVarInt(50).writeBuffer(Buffer.alloc(2)))

      expect(() => decoder.readUVarIntBytes()).toThrow(KafkaJSDecodeError)
    })
  })

  describe('reads past the end of the buffer', () => {
    test('readVarInt throws on an empty buffer', () => {
      expect(() => new Decoder(Buffer.alloc(0)).readVarInt()).toThrow(KafkaJSDecodeError)
    })

    test('readVarInt throws on a truncated varint', () => {
      expect(() => new Decoder(Buffer.from([0x80, 0x80])).readVarInt()).toThrow(KafkaJSDecodeError)
    })

    test('readUVarInt throws on an empty buffer', () => {
      expect(() => new Decoder(Buffer.alloc(0)).readUVarInt()).toThrow(KafkaJSDecodeError)
    })

    test('readUVarInt throws on a truncated varint', () => {
      expect(() => new Decoder(Buffer.from([0x80])).readUVarInt()).toThrow(KafkaJSDecodeError)
    })

    test('readVarLong throws on a truncated varint', () => {
      expect(() => new Decoder(Buffer.from([0x80])).readVarLong()).toThrow(KafkaJSDecodeError)
    })

    test('readInt64 throws when fewer than 8 bytes are left', () => {
      expect(() => new Decoder(Buffer.alloc(7)).readInt64()).toThrow(KafkaJSDecodeError)
    })

    test('readVarInt rejects varints longer than 5 bytes', () => {
      const decoder = new Decoder(Buffer.from([0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x01]))

      expect(() => decoder.readVarInt()).toThrow(KafkaJSInvalidVarIntError)
    })

    test('readVarInt still decodes the extremes of a 32-bit integer', () => {
      expect(decoderFor(new Encoder().writeVarInt(2147483647)).readVarInt()).toBe(2147483647)
      expect(decoderFor(new Encoder().writeVarInt(-2147483648)).readVarInt()).toBe(-2147483648)
    })
  })

  describe('array counts', () => {
    const readElement = decoder => decoder.readInt8()

    test('readArray rejects a negative count other than -1', () => {
      const decoder = decoderFor(new Encoder().writeInt32(-2))

      expect(() => decoder.readArray(readElement)).toThrow(KafkaJSDecodeError)
    })

    test('readArray treats -1 as an empty array', () => {
      const decoder = decoderFor(new Encoder().writeInt32(-1))

      expect(decoder.readArray(readElement)).toEqual([])
    })

    test('readArray rejects a count larger than the remaining bytes before allocating', () => {
      const decoder = decoderFor(new Encoder().writeInt32(2147483647).writeInt8(1))
      const reader = jest.fn(readElement)

      expect(() => decoder.readArray(reader)).toThrow(KafkaJSDecodeError)
      expect(reader).not.toHaveBeenCalled()
    })

    test('readArray accepts a count matching the remaining bytes', () => {
      const decoder = decoderFor(
        new Encoder()
          .writeInt32(2)
          .writeInt8(1)
          .writeInt8(2)
      )

      expect(decoder.readArray(readElement)).toEqual([1, 2])
    })

    test('readArrayAsync rejects a count larger than the remaining bytes', async () => {
      const decoder = decoderFor(new Encoder().writeInt32(2147483647))

      await expect(decoder.readArrayAsync(readElement)).rejects.toThrow(KafkaJSDecodeError)
    })

    test('readVarIntArray rejects a negative count other than -1', () => {
      const decoder = decoderFor(new Encoder().writeVarInt(-2))

      expect(() => decoder.readVarIntArray(readElement)).toThrow(KafkaJSDecodeError)
    })

    test('readVarIntArray treats -1 as an empty array', () => {
      const decoder = decoderFor(new Encoder().writeVarInt(-1))

      expect(decoder.readVarIntArray(readElement)).toEqual([])
    })

    test('readVarIntArray rejects a count of about 2^30 without allocating', () => {
      const decoder = decoderFor(new Encoder().writeVarInt(1073741824).writeInt8(1))
      const reader = jest.fn(readElement)

      expect(() => decoder.readVarIntArray(reader)).toThrow(KafkaJSDecodeError)
      expect(reader).not.toHaveBeenCalled()
    })

    test('readVarIntArray uses the minimum element size', () => {
      const decoder = decoderFor(new Encoder().writeVarInt(3).writeBuffer(Buffer.alloc(5)))

      expect(() => decoder.readVarIntArray(readElement, 2)).toThrow(KafkaJSDecodeError)
    })

    test('readUVarIntArray keeps 0 as null and 1 as empty', () => {
      expect(decoderFor(new Encoder().writeUVarInt(0)).readUVarIntArray(readElement)).toBeNull()
      expect(decoderFor(new Encoder().writeUVarInt(1)).readUVarIntArray(readElement)).toEqual([])
    })

    test('readUVarIntArray rejects a count larger than the remaining bytes', () => {
      const decoder = decoderFor(new Encoder().writeUVarInt(4294967295).writeInt8(1))
      const reader = jest.fn(readElement)

      expect(() => decoder.readUVarIntArray(reader)).toThrow(KafkaJSDecodeError)
      expect(reader).not.toHaveBeenCalled()
    })

    test('readTaggedFields rejects a count larger than the remaining bytes', () => {
      const decoder = decoderFor(new Encoder().writeUVarInt(4294967295).writeInt8(1))

      expect(() => decoder.readTaggedFields()).toThrow(KafkaJSDecodeError)
    })
  })
})
