/** must returns v, failing the test with a message when a lookup found nothing. */
export function must<T>(v: T | null | undefined, what = "value"): T {
  if (v === null || v === undefined) throw new Error(`expected a ${what}, found none`);
  return v;
}
