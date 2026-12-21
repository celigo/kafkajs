const Encoder = require('../encoder')
const Decoder = require('../decoder')
const MessageSet = require('./index')
const MessageSetDecoder = require('./decoder')
const { KafkaJSDecodeError } = require('../../errors')

const messages = [
  {
    offset: '0',
    size: 31,
    crc: 120234579,
    magicByte: 0,
    attributes: 0,
    key: Buffer.from('key-0'),
    value: Buffer.from('some-value-0'),
  },
  {
    offset: '1',
    size: 31,
    crc: -141862522,
    magicByte: 0,
    attributes: 0,
    key: Buffer.from('key-1'),
    value: Buffer.from('some-value-1'),
  },
  {
    offset: '2',
    size: 31,
    crc: 1025004472,
    magicByte: 0,
    attributes: 0,
    key: Buffer.from('key-2'),
    value: Buffer.from('some-value-2'),
  },
]

const Fixtures = {
  v0: {
    uncompressed: {
      data: require('./fixtures/messages_v0_uncompressed.json'),
      output: messages,
    },
    gzip: {
      data: require('./fixtures/messages_v0_GZIP.json'),
      output: messages,
    },
  },
}

describe('Protocol > MessageSet > decoder', () => {
  Object.keys(Fixtures).forEach(version => {
    describe(`message ${version}`, () => {
      Object.keys(Fixtures[version]).forEach(option => {
        test(`decode ${option} messages`, async () => {
          const { data, output } = Fixtures[version][option]
          const decoder = new Decoder(Buffer.from(data))
          await expect(MessageSetDecoder(decoder)).resolves.toEqual(output)
        })
      })
    })
  })

  test('skip partial messages', async () => {
    const messageSet = MessageSet({
      messageVersion: 0,
      entries: [{ key: 'v0-key', value: 'v0-value', offset: 10 }],
    })

    // read some bytes to simulate a partial message
    const messageSetBuffer = messageSet.buffer.slice(Decoder.int32Size(), messageSet.buffer.length)

    const temp = new Encoder()
    temp.buffer = messageSetBuffer

    const { buffer } = new Encoder().writeInt32(messageSet.size()).writeEncoder(temp)
    const decoder = new Decoder(buffer)

    await expect(MessageSetDecoder(decoder)).resolves.toEqual([])
  })

  describe('malformed message sets', () => {
    test('rejects a negative message set size without moving the primary decoder back', async () => {
      const { buffer } = new Encoder().writeInt32(-8).writeBuffer(Buffer.alloc(16))
      const decoder = new Decoder(buffer)

      await expect(MessageSetDecoder(decoder)).rejects.toThrow(KafkaJSDecodeError)
      expect(decoder.offset).toBeGreaterThanOrEqual(Decoder.int32Size())
    })

    test('rejects a negative message size', async () => {
      const { buffer } = new Encoder()
        .writeInt32(16)
        .writeInt64(0)
        .writeInt32(-4)
        .writeBuffer(Buffer.alloc(4))
      const decoder = new Decoder(buffer)

      await expect(MessageSetDecoder(decoder)).rejects.toThrow(KafkaJSDecodeError)
    })
  })
})
