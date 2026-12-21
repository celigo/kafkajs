const Encoder = require('../../../encoder')
const Decoder = require('../../../decoder')
const { KafkaJSDecodeError } = require('../../../../errors')
const recordDecoder = require('./decoder')
const TimestampTypes = require('../../../timestampTypes')

describe('Protocol > RecordBatch > Record > v0', () => {
  test('decodes', async () => {
    const decoder = new Decoder(Buffer.from(require('../../fixtures/v0_record.json')))

    expect(
      recordDecoder(decoder, {
        firstOffset: '0',
        firstTimestamp: '1509827900073',
        magicByte: 2,
      })
    ).toEqual({
      offset: '0',
      magicByte: 2,
      attributes: 0,
      batchContext: {
        firstOffset: '0',
        firstTimestamp: '1509827900073',
        magicByte: 2,
      },
      timestamp: '1509827900073',
      headers: {
        'header-key-0': Buffer.from('header-value-0'),
        'header-key-1': [Buffer.from('header-value-1'), Buffer.from('header-value-2')],
      },
      key: Buffer.from('key-0'),
      value: Buffer.from('some-value-0'),
      isControlRecord: false, // Default to false
    })
  })

  test('uses record batch maxTimestamp when topic is configured with timestamp type LOG_APPEND_TIME', async () => {
    const decoder = new Decoder(Buffer.from(require('../../fixtures/v0_record.json')))
    const batchContext = {
      firstOffset: '0',
      firstTimestamp: '1509827900073',
      magicByte: 2,
      maxTimestamp: '1597425188809',
      timestampType: TimestampTypes.LOG_APPEND_TIME,
    }

    const decoded = recordDecoder(decoder, batchContext)

    expect(decoded.batchContext).toEqual(batchContext)
    expect(decoded.timestamp).toEqual(batchContext.maxTimestamp)
  })

  test('decodes control record', async () => {
    const decoder = new Decoder(Buffer.from(require('../../fixtures/v0_record.json')))

    expect(
      recordDecoder(decoder, {
        firstOffset: '0',
        firstTimestamp: '1509827900073',
        magicByte: 2,
        isControlBatch: true,
      })
    ).toEqual({
      offset: '0',
      magicByte: 2,
      attributes: 0,
      batchContext: {
        firstOffset: '0',
        firstTimestamp: '1509827900073',
        isControlBatch: true,
        magicByte: 2,
      },
      timestamp: '1509827900073',
      headers: {
        'header-key-0': Buffer.from('header-value-0'),
        'header-key-1': [Buffer.from('header-value-1'), Buffer.from('header-value-2')],
      },
      key: Buffer.from('key-0'),
      value: Buffer.from('some-value-0'),
      isControlRecord: true,
    })
  })

  describe('malformed records', () => {
    const batchContext = { firstOffset: '0', firstTimestamp: '1509827900073', magicByte: 2 }

    // Attributes, timestampDelta and offsetDelta, followed by the fields under test
    const recordPrefix = () =>
      new Encoder()
        .writeInt8(0)
        .writeVarLong(0)
        .writeVarInt(0)

    test('decodes a negative value length as a null value, like the broker', () => {
      const { buffer } = recordPrefix()
        .writeVarIntBytes(Buffer.from('key'))
        .writeVarInt(-5)
        .writeVarInt(0)

      const record = recordDecoder(new Decoder(buffer), batchContext)

      expect(record.key).toEqual(Buffer.from('key'))
      expect(record.value).toBeNull()
      expect(record.headers).toEqual({})
    })

    test('does not re-read the key as a header count after a negative value length', () => {
      // The key bytes encode a header count of 2^30 if the cursor ever moves back over them
      const hugeCountBytes = new Encoder().writeVarInt(1073741824).buffer
      const { buffer } = recordPrefix()
        .writeVarIntBytes(hugeCountBytes)
        .writeVarInt(-10)
        .writeVarInt(0)

      const record = recordDecoder(new Decoder(buffer), batchContext)

      expect(record.key).toEqual(hugeCountBytes)
      expect(record.value).toBeNull()
      expect(record.headers).toEqual({})
    })

    test('rejects a header count of about 2^30 without allocating', () => {
      const { buffer } = recordPrefix()
        .writeVarIntBytes(Buffer.from('key'))
        .writeVarIntBytes(Buffer.from('value'))
        .writeVarInt(1073741824)

      expect(() => recordDecoder(new Decoder(buffer), batchContext)).toThrow(KafkaJSDecodeError)
    })

    test('rejects a negative header count other than -1', () => {
      const { buffer } = recordPrefix()
        .writeVarIntBytes(Buffer.from('key'))
        .writeVarIntBytes(Buffer.from('value'))
        .writeVarInt(-2)

      expect(() => recordDecoder(new Decoder(buffer), batchContext)).toThrow(KafkaJSDecodeError)
    })

    test('does not fabricate empty headers from a truncated record', () => {
      const { buffer } = recordPrefix()
        .writeVarIntBytes(Buffer.from('key'))
        .writeVarIntBytes(Buffer.from('value'))
        .writeVarInt(3)

      expect(() => recordDecoder(new Decoder(buffer), batchContext)).toThrow(KafkaJSDecodeError)
    })

    test('rejects a truncated record', () => {
      const { buffer } = recordPrefix().writeVarInt(100)

      expect(() => recordDecoder(new Decoder(buffer), batchContext)).toThrow(KafkaJSDecodeError)
    })
  })
})
