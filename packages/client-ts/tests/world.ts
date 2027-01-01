/** Fake servers at addresses, and clients of them. */
import { spyOn } from "bun:test";
import {
  type Client,
  type ClusterOptions,
  cluster,
  type Op,
  type Transport,
} from "../src/index";
import { Fake } from "./fake";
import { must } from "./must";

/** Longer than any test. */
export const NEVER = 3_600_000;

/** Drops a server at its first failure, and asks it again soon. */
export const quick = { failures: 1, retryMs: 1 };

export class World {
  readonly fakes = new Map<string, Fake>();
  /** The addresses that were connected to. */
  readonly opened: string[] = [];
  /** What is done to a connection before it is used. */
  dress: (addr: string, t: Fake) => Transport = (_, t) => t;

  /** A server at `<zone>:<n>`, called that if it has no `name`. */
  add(addr: string, name = addr, instance = "0"): Fake {
    const [zone = ""] = addr.split(":");
    const fake = new Fake(name, zone);
    fake.become({ instance });
    this.fakes.set(addr, fake);
    return fake;
  }

  /** The server at `addr`. */
  at(addr: string): Fake {
    return must(this.fakes.get(addr));
  }

  open = (host: string, port: number): Promise<Transport> => {
    const addr = `${host}:${port}`;
    this.opened.push(addr);
    const fake = this.fakes.get(addr);
    if (fake === undefined) return Promise.reject(new Error("refused"));
    // As one that was not connected to before.
    fake.isOpen = true;
    fake.identity = null;
    return Promise.resolve(this.dress(addr, fake));
  };

  /** A client of one zone with all servers. */
  cluster(options: Partial<ClusterOptions> = {}): Promise<Client> {
    return cluster({
      ...(options.zones === undefined &&
        options.discover === undefined && { servers: [...this.fakes.keys()] }),
      open: this.open,
      failover: { failures: 1, retryMs: NEVER },
      ...options,
    } as ClusterOptions);
  }

  /** A client of the zones that the servers are in, in the order added. */
  zones(options: Partial<ClusterOptions> = {}): Promise<Client> {
    const zones = Map.groupBy(
      this.fakes.keys(),
      (addr) => addr.split(":")[0] as string,
    );
    return this.cluster({
      zones: [...zones].map(([name, servers]) => ({ name, servers })),
      ...options,
    } as Partial<ClusterOptions>);
  }

  /** Have no server have an invalidation log. */
  withoutLog(): this {
    for (const fake of this.fakes.values()) fake.become({ hasLog: false });
    return this;
  }

  /** Have the servers in `zone` fail with `e`, or answer again. */
  fail(zone: string, e: Error | null): void {
    for (const [addr, fake] of this.fakes)
      if (addr.startsWith(`${zone}:`)) fake.fail = e;
  }
}

/** Have each timer take what `ms` makes of its time, until this is disposed of. */
export function timed(ms: (asked: number) => number) {
  const { setTimeout: real } = globalThis;
  return spyOn(globalThis, "setTimeout").mockImplementation(((
    f: () => void,
    asked: number,
  ) => real(f, ms(asked))) as typeof setTimeout);
}

/** A fake that answers what `hold` says to only once it is let go. */
export function holding(
  fake: Fake,
  hold: (op: Op) => boolean,
): { letGo: () => void; held: () => number } {
  const waiting: (() => void)[] = [];
  const real = fake.request.bind(fake);
  fake.request = async (frame, to) => {
    if (hold(frame[0] as Op))
      await new Promise<void>((done) => {
        waiting.push(done);
      });
    return real(frame, to);
  };
  return {
    letGo: () => {
      for (const go of waiting.splice(0)) go();
    },
    held: () => waiting.length,
  };
}
