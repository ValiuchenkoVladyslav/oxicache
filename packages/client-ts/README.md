# @oxicache/client

TypeScript client for [oxicache](https://github.com/ValiuchenkoVladyslav/oxicache), an in-memory
cache server. TCP transport for Node 22+ and Bun, HTTP transport for anywhere with `fetch`.

```ts
import { cluster } from "@oxicache/client";
import { tcp } from "@oxicache/client/transport/tcp";

const cache = await cluster({
  servers: ["127.0.0.1:4433"], // every server, of every zone
  open: (host, port) => tcp({ host, port, token: "s3cret" }),
});

await cache.set("user:7", { id: 7, name: "alice" }, { ttl: 60_000 }); // milliseconds
const user = await cache.get<{ id: number; name: string }>("user:7"); // or null
cache.close();
```

A server on the same machine can be reached at its Unix socket: start it with
`--unix-socket /run/oxicache/sock` and give that path in `servers`, with the same `open`.

Over HTTP the servers are given with their names and zones, as `{ name, zone, addr }`, and whatever a
call did not wait for is handed to the runtime with `ctx.waitUntil(cache.flush())`. With `confirm: "all"`
a write or delete that a zone did not confirm fails with an `UnconfirmedError` instead of going unnoticed.

Batches, leases, compression, clusters, zones, DNS discovery and TLS are described in the
[main README](https://github.com/ValiuchenkoVladyslav/oxicache#typescript-client).
