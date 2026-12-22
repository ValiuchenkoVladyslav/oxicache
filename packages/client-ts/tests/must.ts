import type { Client } from "../src/index";

/** Narrow away null/undefined in tests, failing with a clear message. */
export function must<T>(v: T | null | undefined): T {
  if (v === null || v === undefined) throw new Error("expected a value");
  return v;
}

/** A key that `c` sends to the server `name`. */
export function keyOn(c: Client, name: string): string {
  return must(
    Array.from({ length: 10_000 }, (_, i) => `key:${i}`).find(
      (k) => c.nodeFor(k) === name,
    ),
  );
}

/** Resolves once `cond` holds, polling; fails after 10 s. */
export async function until(cond: () => boolean): Promise<void> {
  const deadline = Date.now() + 10_000;
  while (!cond()) {
    if (Date.now() > deadline) throw new Error("condition never held");
    // biome-ignore lint/performance/noAwaitInLoops: polling is sequential by nature
    await Bun.sleep(1);
  }
}
