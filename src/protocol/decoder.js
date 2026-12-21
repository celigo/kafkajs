const {
  KafkaJSInvalidVarIntError,
  KafkaJSInvalidLongError,
  KafkaJSDecodeError,
} = require('../errors')
const Long = require('../utils/long')

const INT8_SIZE = 1
const INT16_SIZE = 2
const INT32_SIZE = 4
const INT64_SIZE = 8
const DOUBLE_SIZE = 8

const MOST_SIGNIFICANT_BIT = 0x80 // 128
const OTHER_BITS = 0x7f // 127

// A varint encoding a 32-bit integer has at most 5 bytes, the last one read at a shift of 28
const MAX_VARINT_SHIFT = 28

// Every tagged field has at least a tag and a length, each at least 1 byte
const MIN_TAGGED_FIELD_SIZE = 2

module.exports = class Decoder {
  static int32Size() {
    return INT32_SIZE
  }

  static decodeZigZag(value) {
    return (value >>> 1) ^ -(value & 1)
  }

  static decodeZigZag64(longValue) {
    return longValue.shiftRightUnsigned(1).xor(longValue.and(Long.fromInt(1)).negate())
  }

  constructor(buffer) {
    this.buffer = buffer
    this.offset = 0
  }

  /**
   * Throws unless `length` bytes can be read from the current offset.
   * Lengths come from the wire, so they are never trusted.
   */
  ensureAvailable(length) {
    if (!Number.isInteger(length) || length < 0 || length > this.buffer.length - this.offset) {
      throw new KafkaJSDecodeError(
        `Invalid length: ${length} byte(s) requested at offset ${this.offset} of ${this.buffer.length}`
      )
    }
  }

  /**
   * Throws unless an array of `count` elements, each taking at least `minElementSize`
   * bytes, can fit in the remaining bytes. Must run before allocating or looping.
   */
  ensureArrayCount(count, minElementSize = 1) {
    const remaining = this.buffer.length - this.offset
    if (!Number.isInteger(count) || count < 0 || count * minElementSize > remaining) {
      throw new KafkaJSDecodeError(
        `Invalid array count: ${count} element(s) at offset ${this.offset} with ${remaining} byte(s) left`
      )
    }
  }

  readByte() {
    if (this.offset >= this.buffer.length) {
      throw new KafkaJSDecodeError(
        `Tried to read past the end of the buffer (${this.buffer.length})`
      )
    }
    return this.buffer[this.offset++]
  }

  readInt8() {
    const value = this.buffer.readInt8(this.offset)
    this.offset += INT8_SIZE
    return value
  }

  canReadInt16() {
    return this.canReadBytes(INT16_SIZE)
  }

  readInt16() {
    const value = this.buffer.readInt16BE(this.offset)
    this.offset += INT16_SIZE
    return value
  }

  canReadInt32() {
    return this.canReadBytes(INT32_SIZE)
  }

  readInt32() {
    const value = this.buffer.readInt32BE(this.offset)
    this.offset += INT32_SIZE
    return value
  }

  canReadInt64() {
    return this.canReadBytes(INT64_SIZE)
  }

  readInt64() {
    this.ensureAvailable(INT64_SIZE)
    const first = this.buffer[this.offset]
    const last = this.buffer[this.offset + 7]

    const low =
      (first << 24) + // Overflow
      this.buffer[this.offset + 1] * 2 ** 16 +
      this.buffer[this.offset + 2] * 2 ** 8 +
      this.buffer[this.offset + 3]
    const high =
      this.buffer[this.offset + 4] * 2 ** 24 +
      this.buffer[this.offset + 5] * 2 ** 16 +
      this.buffer[this.offset + 6] * 2 ** 8 +
      last
    this.offset += INT64_SIZE

    return (BigInt(low) << 32n) + BigInt(high)
  }

  readDouble() {
    const value = this.buffer.readDoubleBE(this.offset)
    this.offset += DOUBLE_SIZE
    return value
  }

  readString() {
    const byteLength = this.readInt16()

    // Like the broker, any negative length is a null string
    if (byteLength < 0) {
      return null
    }

    this.ensureAvailable(byteLength)
    const stringBuffer = this.buffer.slice(this.offset, this.offset + byteLength)
    const value = stringBuffer.toString('utf8')
    this.offset += byteLength
    return value
  }

  readVarIntString() {
    const byteLength = this.readVarInt()

    // Like the broker, any negative length is a null string
    if (byteLength < 0) {
      return null
    }

    this.ensureAvailable(byteLength)
    const stringBuffer = this.buffer.slice(this.offset, this.offset + byteLength)
    const value = stringBuffer.toString('utf8')
    this.offset += byteLength
    return value
  }

  readUVarIntString() {
    const byteLength = this.readUVarInt()

    if (byteLength === 0) {
      return null
    }

    this.ensureAvailable(byteLength - 1)
    const stringBuffer = this.buffer.slice(this.offset, this.offset + byteLength - 1)
    const value = stringBuffer.toString('utf8')

    this.offset += byteLength - 1
    return value
  }

  canReadBytes(length) {
    return Buffer.byteLength(this.buffer) - this.offset >= length
  }

  /**
   * @param {number} [byteLength] Size to read. When omitted it is read from the buffer as a
   *   nullable int32 prefix, where (like the broker) any negative length is null. An explicit
   *   size is always required to be valid, e.g. a frame size must never decode to null.
   */
  readBytes(byteLength) {
    if (byteLength === undefined) {
      byteLength = this.readInt32()

      if (byteLength < 0) {
        return null
      }
    }

    this.ensureAvailable(byteLength)
    const stringBuffer = this.buffer.slice(this.offset, this.offset + byteLength)
    this.offset += byteLength
    return stringBuffer
  }

  readVarIntBytes() {
    const byteLength = this.readVarInt()

    // Like the broker, any negative length is null
    if (byteLength < 0) {
      return null
    }

    this.ensureAvailable(byteLength)
    const stringBuffer = this.buffer.slice(this.offset, this.offset + byteLength)
    this.offset += byteLength
    return stringBuffer
  }

  readUVarIntBytes() {
    const byteLength = this.readUVarInt()

    if (byteLength === 0) {
      return null
    }

    this.ensureAvailable(byteLength - 1)
    const stringBuffer = this.buffer.slice(this.offset, this.offset + byteLength)
    this.offset += byteLength - 1
    return stringBuffer
  }

  readBoolean() {
    return this.readInt8() === 1
  }

  readAll() {
    const result = this.buffer.slice(this.offset)
    this.offset += Buffer.byteLength(this.buffer)
    return result
  }

  readArray(reader) {
    const length = this.readInt32()

    if (length === -1) {
      return []
    }

    this.ensureArrayCount(length)
    const array = new Array(length)
    for (let i = 0; i < length; i++) {
      array[i] = reader(this)
    }

    return array
  }

  readVarIntArray(reader, minElementSize = 1) {
    const length = this.readVarInt()

    if (length === -1) {
      return []
    }

    this.ensureArrayCount(length, minElementSize)
    const array = new Array(length)
    for (let i = 0; i < length; i++) {
      array[i] = reader(this)
    }

    return array
  }

  /* According to the protocol type documentation: https://kafka.apache.org/protocol#protocol_types,
  a compact array with length zero is a null array. An array with length 1 is an empty array. */
  readUVarIntArray(reader) {
    const length = this.readUVarInt()

    if (length === 0) {
      return null
    }

    this.ensureArrayCount(length - 1)
    const array = new Array(length - 1)
    for (let i = 0; i < length - 1; i++) {
      array[i] = reader(this)
    }

    return array
  }

  async readArrayAsync(reader) {
    const length = this.readInt32()

    if (length === -1) {
      return []
    }

    this.ensureArrayCount(length)
    const array = new Array(length)
    for (let i = 0; i < length; i++) {
      array[i] = await reader(this)
    }

    return array
  }

  readVarInt() {
    let currentByte
    let result = 0
    let i = 0

    do {
      if (i > MAX_VARINT_SHIFT) {
        throw new KafkaJSInvalidVarIntError('Invalid VarInt, must contain 5 bytes or less')
      }
      currentByte = this.readByte()
      result += (currentByte & OTHER_BITS) << i
      i += 7
    } while (currentByte >= MOST_SIGNIFICANT_BIT)

    return Decoder.decodeZigZag(result)
  }

  // By default JavaScript's numbers are of type float64, performing bitwise operations converts the numbers to a signed 32-bit integer
  // Unsigned Right Shift Operator >>> ensures the returned value is an unsigned 32-bit integer
  readUVarInt() {
    let currentByte
    let result = 0
    let i = 0
    while (((currentByte = this.readByte()) & MOST_SIGNIFICANT_BIT) !== 0) {
      result |= (currentByte & OTHER_BITS) << i
      i += 7
      if (i > 28) {
        throw new KafkaJSInvalidVarIntError('Invalid VarInt, must contain 5 bytes or less')
      }
    }
    result |= currentByte << i
    return result >>> 0
  }

  readTaggedFields() {
    const numberOfTaggedFields = this.readUVarInt()

    if (numberOfTaggedFields === 0) {
      return null
    }

    this.ensureArrayCount(numberOfTaggedFields, MIN_TAGGED_FIELD_SIZE)
    const taggedFields = {}

    for (let i = 0; i < numberOfTaggedFields; i++) {
      // Right now this will read tag, the field length, and then length number of bytes for the field value skipping over the tag
      this.readUVarInt()
      this.readUVarIntBytes()
    }

    return taggedFields
  }

  readVarLong() {
    let currentByte
    let result = Long.fromInt(0)
    let i = 0

    do {
      if (i > 63) {
        throw new KafkaJSInvalidLongError('Invalid Long, must contain 9 bytes or less')
      }
      currentByte = this.readByte()
      result = result.add(Long.fromInt(currentByte & OTHER_BITS).shiftLeft(i))
      i += 7
    } while (currentByte >= MOST_SIGNIFICANT_BIT)

    return Decoder.decodeZigZag64(result)
  }

  slice(size) {
    this.ensureNonNegativeSize(size)
    return new Decoder(this.buffer.slice(this.offset, this.offset + size))
  }

  forward(size) {
    this.ensureNonNegativeSize(size)
    this.offset += size
  }

  /**
   * Unlike `ensureAvailable`, the size may exceed the remaining bytes: partial
   * record batches and message sets at the tail of a Fetch response are expected.
   * The read offset must never move backwards.
   */
  ensureNonNegativeSize(size) {
    if (!Number.isInteger(size) || size < 0) {
      throw new KafkaJSDecodeError(`Invalid size: ${size}`)
    }
  }
}
