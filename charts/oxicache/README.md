# oxicache Helm chart

One StatefulSet for each zone, and one headless Service for all of them. Pod names become server names,
so a pod that is recreated on another node keeps its keys.

```sh
helm install cache charts/oxicache \
  --set image.repository=registry.example.com/oxicache --set image.tag=0.1.0 \
  --set token.value=s3cret \
  --set 'zones={eu-1a,eu-1b}' --set zoneNodeLabel=topology.kubernetes.io/zone \
  --set replicas=2 --set capacity=4G
```

This is two copies of the cache, each split over two servers. There is no public image: build one from
the repository's `Dockerfile`. Every setting is described in [values.yaml](values.yaml).

## Clients

All servers are under one SRV name, whatever their zone; each tells clients what it is called and where
it is. A release called `cache` in the namespace `prod` is

```
_oxicache._tcp.cache-oxicache.prod.svc.cluster.local
```

- Set `OXICACHE_ZONE` in client pods if you know their zone, such as with one Deployment for each.
  Otherwise they read from the zone that answers fastest.
- For clients over HTTP, set `http.enabled` and list the pods: `cache-oxicache-eu-1a-0` in zone `eu-1a` is
  at `cache-oxicache-eu-1a-0.cache-oxicache.prod.svc.cluster.local:4434`.

## Things to know

- **io_uring.** The server needs it and the default seccomp profiles refuse it, so pods run without one.
  A namespace that enforces the `baseline` or `restricted` Pod Security Standard does not take them; give
  `seccompProfile` a `Localhost` profile that allows the io_uring calls there. Some managed nodes switch
  io_uring off in the kernel, and there the server does not start.
- **Memory.** `capacity` bounds the whole process at every moment, whatever is written: under the worst
  traffic of `bench/compare/hard.sh`, servers of 128 MiB, 512 MiB and 1 GiB peaked at 7, 10 and 14 MiB
  above it, 4 of them the program itself. Put `resources.limits.memory` 32 MiB and a sixteenth above it.
  Only what clients leave unfinished can take more: values sent in part and answers nobody reads are kept
  until the connection ends, and once they come to nearly all of the `capacity`, they go over it.
- **More servers.** `replicas` can change at any time, unless there is a snapshot. A key that moves to
  another server is read from another zone if that has it. All zones change at once, so some keys move in
  every one and are missed. To miss none, change one zone at a time with `kubectl scale`, refill in
  between, and then `helm upgrade`. After that, Helm 4 refuses another number of `replicas` unless you add
  `--force-conflicts`.
- **Fewer servers.** Before you take away servers that you have added, wait for about as long as your
  entries live. The other servers still have what they held before, and would be asked for those keys
  again: clients would read old values.
- **More zones.** A new zone starts empty. It is filled by writes, and by reads, which copy what they miss
  from another zone. The home zone is the one that sorts first: adding one before it moves counters, locks
  and rate limits to it, and those start anew.
- **A zone without pods.** One that has none left with an address (scaled to 0, or all of its nodes gone)
  leaves DNS, and clients that follow DNS take it for removed after three lookups. If it was the home zone,
  the next one is home until it is back. Pods that are down but still there keep it.
- **Snapshots** are for a single server, and the chart refuses `snapshot.enabled` with more: one of several
  would come back with keys that were deleted while it was away. Kubernetes does not let `helm upgrade`
  change a StatefulSet's volumes. To change `snapshot.enabled`, `size` or `storageClass` on a release,
  first delete its StatefulSets, and with them the pods, the volume and the cache: `kubectl delete
  statefulset -l app.kubernetes.io/instance=cache`. The upgrade makes them anew. `helm uninstall` deletes
  the volume too, so that no later release starts with an old cache.
- **A new certificate** in the Secret is used once the pods are replaced, as in an upgrade.

## Upgrades

A server that restarts is empty, and what it held is only in the other zones. So with several zones
`helm upgrade` replaces no pod: go zone by zone, the home zone (the first by name) last.

1. Upgrade the release. Nothing restarts yet, but a pod that is recreated from now on is a new one.

   ```sh
   helm upgrade cache charts/oxicache --reuse-values --set image.tag=0.2.0
   ```

2. Replace a few servers of one zone, and wait until they are ready.

   ```sh
   kubectl delete pod cache-oxicache-eu-1b-0
   ```

   ```sh
   kubectl wait --for=condition=Ready pod/cache-oxicache-eu-1b-0 --timeout=120s
   ```

3. Wait until reads hit there again (`oxicache_get_hits_total` against `oxicache_get_misses_total` in
   `/metrics`) and the load on what is behind the cache is back to normal. Then go on with the next few
   of the zone.
4. Before the next zone, wait for about as long as your entries live, or until `oxicache_items` is close
   to what the other zones have. **A good hit rate is not enough here**: what a read copies from the other
   zone stays for a minute at most, and only what was written since is there to stay. What the first zone
   does not hold by then is lost with the second.

The servers of the home zone take counters, locks and rate limits with them, which start anew. Anything
else that changes the pods goes the same way, but for the token.

**A new token** does not go zone by zone: a client has one token, and does not start while any server refuses
it. Upgrade the release, delete all of its pods at once, and restart the clients with the new token. Until
then their calls fail, and the cache starts empty.

With one zone Kubernetes restarts the servers one after another by itself, and each loses its keys. It waits
40 s after each, for clients to find that it is back. If the source cannot take that, set
`updateStrategy=OnDelete` and pace it as above.
