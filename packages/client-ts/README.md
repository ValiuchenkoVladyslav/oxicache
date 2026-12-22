# @oxicache/client

TypeScript client for [oxicache](https://github.com/ValiuchenkoVladyslav/oxicache), an in-memory
cache server. TCP transport for Node 22+ and Bun, HTTP transport for anywhere with `fetch`.

```ts
import { cluster } from "@oxicache/client";
import { tcp } from "@oxicache/client/transport/tcp";

const cache = await cluster({
  servers: [{ name: "cache-0", addr: "127.0.0.1:4433" }],
  open: (host, port) => tcp({ host, port, token: "s3cret" }),
});

await cache.set("user:7", { id: 7, name: "alice" }, { ttl: 60_000 }); // milliseconds
const user = await cache.get<{ id: number; name: string }>("user:7"); // or null
cache.close();
```

Batches, leases, compression, clusters, DNS discovery and TLS are described in the
[main README](https://github.com/ValiuchenkoVladyslav/oxicache#typescript-client).
