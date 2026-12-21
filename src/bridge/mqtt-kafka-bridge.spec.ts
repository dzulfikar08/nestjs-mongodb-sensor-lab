import { describe, expect, it } from 'bun:test';
import { senderOf } from './mqtt-kafka-bridge.js';

describe('bridge partition key', () => {
  it("is the telegram's EURID, upper case", () => {
    expect(
      senderOf(Buffer.from('{"senderId":"0581a3f2","rorg":"A5","data":"00"}')),
    ).toBe('0581A3F2');
  });

  it('is absent when there is no valid EURID (the message still goes through)', () => {
    expect(senderOf(Buffer.from('not json'))).toBeUndefined();
    expect(senderOf(Buffer.from('{"senderId":42}'))).toBeUndefined();
    expect(senderOf(Buffer.from('{"senderId":"xyz"}'))).toBeUndefined();
    expect(senderOf(Buffer.from('null'))).toBeUndefined();
  });
});
