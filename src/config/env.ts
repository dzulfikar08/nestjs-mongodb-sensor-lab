// Small parsers for environment variables. Each throws on a bad value, so a typo in
// the environment stops the app at startup instead of changing its behaviour quietly.
// An empty string counts as "not set".

type Env = Record<string, string | undefined>;

const read = (env: Env, name: string) => {
  const value = env[name]?.trim();
  return value === '' ? undefined : value;
};

export function required(env: Env, name: string): string {
  const value = read(env, name);
  if (value === undefined) throw new Error(`${name} must be set`);
  return value;
}

export function optional(env: Env, name: string): string | undefined {
  return read(env, name);
}

export function int(env: Env, name: string, fallback: number, min = 0): number {
  const value = read(env, name);
  if (value === undefined) return fallback;
  const n = Number(value);
  if (!Number.isInteger(n) || n < min)
    throw new Error(`${name} must be an integer >= ${min}, got "${value}"`);
  return n;
}

export function flag(env: Env, name: string, fallback: boolean): boolean {
  const value = read(env, name);
  if (value === undefined) return fallback;
  if (value === '1' || value === 'true') return true;
  if (value === '0' || value === 'false') return false;
  throw new Error(`${name} must be 1/0 or true/false, got "${value}"`);
}

export function oneOf<T extends string>(
  env: Env,
  name: string,
  values: readonly T[],
  fallback: T,
): T {
  const value = read(env, name);
  if (value === undefined) return fallback;
  if (!values.includes(value as T))
    throw new Error(
      `${name} must be one of ${values.join(', ')}, got "${value}"`,
    );
  return value as T;
}
