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
- **Memory.** `capacity` bounds the whole process, but not at every moment. Put `resources.limits.memory`
  some way above it, and at twice it where values may turn from small to large all at once: with a full
  cache of 8-byte values and then 20 KB ones as fast as they could be sent, servers of 128 MiB to 1 GiB
  peaked at 1.4 to 2 times their `capacity`, and were back within it after two to six seconds.
- **More servers.** `replicas` can change at any time. A key that moves to another server is read from
  another zone if that has it. All zones change at once, so some keys move in every one and are missed. To
  miss none, change one zone at a time with `kubectl scale`, refill in between, and then `helm upgrade`.
- **More zones.** A new zone starts empty and is filled by writes, and by leases on its misses. The home
  zone is the one that sorts first: adding one before it moves counters, locks and rate limits to it, and
  those start anew.
- **A zone without pods.** One that has none left with an address (scaled to 0, or all of its nodes gone)
  leaves DNS, and clients that follow DNS take it for removed after three lookups. If it was the home zone,
  the next one is home until it is back. Pods that are down but still there keep it.
- **Upgrades** restart one server in each zone at a time, but do all zones at once, so some keys are missed in
  every zone. `snapshot.enabled` keeps what the servers held.
- **Snapshots later.** Kubernetes does not let `helm upgrade` change a StatefulSet's volumes. To change
  `snapshot.enabled`, `size` or `storageClass` on a release, first delete its StatefulSets, and with them
  the pods and what they hold in memory: `kubectl delete statefulset -l app.kubernetes.io/instance=cache`.
  The upgrade makes them anew. A volume that is there already stays as it is.
- **A new certificate** in the Secret is used after `kubectl rollout restart`.
