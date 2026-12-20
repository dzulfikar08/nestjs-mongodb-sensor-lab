import { describe, expect, it } from 'bun:test';
import { flag, int, oneOf, required } from './env.js';

describe('env parsers', () => {
  it('treats empty strings as unset', () => {
    expect(int({ X: '' }, 'X', 7)).toBe(7);
    expect(() => required({ X: ' ' }, 'X')).toThrow('X must be set');
  });

  it('rejects values that would otherwise be read wrongly', () => {
    expect(() => int({ X: '5s' }, 'X', 1)).toThrow();
    expect(() => flag({ X: 'yes' }, 'X', true)).toThrow();
    expect(() =>
      oneOf({ X: 'Landing' }, 'X', ['direct', 'landing'], 'direct'),
    ).toThrow();
  });

  it('parses the forms the benchmarks pass', () => {
    expect(flag({ X: '0' }, 'X', true)).toBe(false);
    expect(int({ X: '60000' }, 'X', 1)).toBe(60000);
    expect(oneOf({ X: 'landing' }, 'X', ['direct', 'landing'], 'direct')).toBe(
      'landing',
    );
  });
});
