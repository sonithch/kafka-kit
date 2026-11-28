import assert from "node:assert/strict";

/**
 * Assert that `fn` throws an Error whose message names `field` and contains
 * none of `secrets` (also checked in the cause chain).
 */
export function assertThrowsWithoutSecrets(fn: () => unknown, field: string, secrets: readonly string[]): void {
  let caught: unknown;
  try {
    fn();
  } catch (err) {
    caught = err;
  }
  assert.ok(caught instanceof Error, `expected an Error naming '${field}'`);
  assert.ok(caught.message.includes(field), `message should name ${field}: ${caught.message}`);
  for (let e: unknown = caught; e instanceof Error; e = e.cause) {
    for (const secret of secrets) {
      assert.ok(!e.message.includes(secret), `message must not contain a secret: ${e.message}`);
    }
  }
}
