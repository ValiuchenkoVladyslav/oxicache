import { resolve } from "node:path";
import type { Subprocess } from "bun";
import type { Client } from "../src/index";
import { type TcpOptions, tcp } from "../src/transport/tcp";
import { over } from "./over";

const root = resolve(import.meta.dir, "../../..");
const bin = resolve(root, "target/debug/oxicache-server");
/** The command line client. */
export const CLI = resolve(root, "target/debug/oxicache-cli");
/** The fixture leaf certificate + key (`localhost`, `127.0.0.1`, `::1`). */
export const SERVER_PEM = resolve(root, "testdata/tls/server.pem");
/** The fixture CA that issued it, as PEM text for a client to trust. */
export const CA_PEM = await Bun.file(
  resolve(root, "testdata/tls/ca.pem"),
).text();

// Here and not in a hook, which has 5 s: a build can take longer.
const build = Bun.spawn(
  ["cargo", "build", "-p", "oxicache-server", "-p", "oxicache-cli"],
  { cwd: root, stdout: "inherit", stderr: "inherit" },
);
if ((await build.exited) !== 0) throw new Error("cargo build failed");

/** Bun insists on a `data` handler even for sockets that never receive. */
const ignore = () => {
  // nothing to read
};

/** A loopback port that was free a moment ago: for one nobody listens on. */
export function freePort(): number {
  const l = Bun.listen({
    hostname: "127.0.0.1",
    port: 0,
    socket: { data: ignore },
  });
  const port = l.port;
  l.stop(true);
  return port;
}

/** What a server logs for each listener it has bound, and to which port. */
const LISTENING = /listening \((tcp|http)\) addr=\S+:(\d+)/g;

/**
 * The ports a server says it listens on, read from its log; rejects if it exits
 * first, or says nothing for `timeoutMs`. The log is read to its end after
 * that, so that the server never waits for room in the pipe.
 */
function listening(
  log: ReadableStream<Uint8Array>,
  timeoutMs = 10_000,
): Promise<{ port: number; httpPort: number }> {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(
      () => reject(new Error(`server not listening within ${timeoutMs} ms`)),
      timeoutMs,
    );
    const read = async () => {
      const utf8 = new TextDecoder();
      let text: string | null = "";
      for await (const chunk of log) {
        if (text === null) continue;
        text += utf8.decode(chunk, { stream: true });
        // Whole lines only: a chunk may end within a port.
        const lines = text.slice(0, text.lastIndexOf("\n") + 1);
        const ports = new Map(
          [...lines.matchAll(LISTENING)].map((m) => [m[1], Number(m[2])]),
        );
        const port = ports.get("tcp");
        const httpPort = ports.get("http");
        if (port === undefined || httpPort === undefined) continue;
        clearTimeout(timer);
        resolve({ port, httpPort });
        text = null;
      }
      // Nothing changes if it has listened.
      reject(new Error("server exited before listening"));
    };
    read()
      .catch(reject)
      .finally(() => clearTimeout(timer));
  });
}

export interface TestServer {
  /** What it is called, and the zone it is in. */
  name: string;
  zone: string;
  port: number;
  httpPort: number;
  /** Where the HTTP listener is and its token, as `http()` takes them; `tls`
   * when started with `OXICACHE_TLS_CERT`. */
  http: { host: string; port: number; tls: boolean; token: string };
  proc: Subprocess;
  /** Kill the server; resolves once it has exited and its ports are free again. */
  stop(): Promise<void>;
  [Symbol.asyncDispose](): Promise<void>;
}

let started = 0;

/**
 * Start a server on loopback ports of its own choosing (TCP and HTTP) and wait
 * until it is listening: a port picked here could be taken by the time the
 * server binds it. `env` adds to or overrides its `OXICACHE_*` defaults (token
 * `any`, zone `a`, and a name no other has); `port` pins the TCP port, so a restart lands where a client expects.
 */
export async function startServer(
  env: Record<string, string> = {},
  port = 0,
): Promise<TestServer> {
  started++;
  const {
    OXICACHE_NAME: name = `s${started}`,
    OXICACHE_ZONE: zone = "a",
    OXICACHE_TOKEN: token = "any",
  } = env;
  const proc = Bun.spawn([bin], {
    cwd: root,
    stdout: "pipe",
    stderr: "ignore",
    env: {
      ...process.env,
      // The log is read: plain, and with the lines that name the ports.
      NO_COLOR: "1",
      RUST_LOG: "info",
      OXICACHE_TCP_ADDR: `127.0.0.1:${port}`,
      OXICACHE_HTTP_ADDR: "127.0.0.1:0",
      OXICACHE_CAPACITY: "256M",
      ...env,
      OXICACHE_TOKEN: token,
      OXICACHE_NAME: name,
      OXICACHE_ZONE: zone,
    },
  });
  const stop = async () => {
    proc.kill();
    await proc.exited;
  };
  try {
    const bound = await listening(proc.stdout);
    return {
      ...bound,
      name,
      zone,
      http: {
        host: "127.0.0.1",
        port: bound.httpPort,
        tls: Boolean(env.OXICACHE_TLS_CERT),
        token,
      },
      proc,
      stop,
      [Symbol.asyncDispose]: stop,
    };
  } catch (e) {
    await stop();
    throw e;
  }
}

/** The TCP transport of the server, or the fake, on `port`. */
export function dial(
  { port }: { port: number },
  options: Partial<TcpOptions> = {},
): ReturnType<typeof tcp> {
  return tcp({ host: "127.0.0.1", port, token: "any", ...options });
}

/** A client over {@link dial}. */
export function connect(
  server: { port: number },
  options: Partial<TcpOptions> = {},
): Promise<Client> {
  return over(dial(server, options));
}
