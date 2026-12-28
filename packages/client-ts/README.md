# @oxicache/client

TypeScript client for [oxicache](https://github.com/ValiuchenkoVladyslav/oxicache), an in-memory
cache server. TCP transport for Node 22+ and Bun, HTTP transport for anywhere with `fetch`.

```ts
import { cluster } from "@oxicache/client";
import { tcp } from "@oxicache/client/transport/tcp";

const cache = await cluster({
  servers: ["127.0.0.1:4433"], // every server
  open: (host, port) => tcp({ host, port, token: "s3cret" }),
});

await cache.set("user:7", { id: 7, name: "alice" }, { ttl: 60_000 }); // milliseconds
const user = await cache.get<{ id: number; name: string }>("user:7"); // or null
cache.close();
```

A server on the same machine can be reached at its Unix socket: start it with
`--unix-socket /run/oxicache/sock` and give that path in `servers`, with the same `open`.

With several zones they are listed zone by zone. The client uses only its home zone, and another one,
in the order they are listed, only while home is down:

```ts
const cache = await cluster({
  zones: [
    { name: "eu-1a", servers: ["10.0.1.1:4433", "10.0.1.2:4433"] },
    { name: "eu-1b", servers: ["10.0.2.1:4433", "10.0.2.2:4433"] },
  ],
  home: "eu-1b", // else OXICACHE_ZONE, else the first one
  open: (host, port) => tcp({ host, port, token: "s3cret" }),
});
```

Over HTTP a server of a named zone can be given with its own name, as `{ name, addr }`. Then the client
makes no request before the first call, which is what a worker wants that lives for one request.

Batches, leases, compression, clusters, zones, DNS discovery and TLS are described in the
[main README](https://github.com/ValiuchenkoVladyslav/oxicache#typescript-client).
