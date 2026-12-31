# oxicache Helm chart

One StatefulSet and one headless Service for each zone. Pod names become server names, so a pod that is
recreated on another node keeps its keys.

```sh
helm install cache charts/oxicache \
  --set image.repository=registry.example.com/oxicache --set image.tag=0.1.0 \
  --set token.value=s3cret --set replicas=3 --set capacity=4G
```

This is one zone, whose keys are split over three servers. There is no public image: build one from the
repository's `Dockerfile`. Every setting is described in [values.yaml](values.yaml).

Several zones need an [invalidation log](../../README.md#the-invalidation-log), in NATS or Kafka, which the
chart does not install:

```sh
helm install cache charts/oxicache \
  --set image.repository=registry.example.com/oxicache --set image.tag=0.1.0 \
  --set token.value=s3cret --set replicas=3 --set capacity=4G \
  --set 'zones={eu-1a,eu-1b}' --set zoneNodeLabel=topology.kubernetes.io/zone \
  --set log.url=nats://nats.nats:4222
```

## Clients

Each zone has an SRV name of its own. For a release called `cache` in the namespace `prod` these are

```
_oxicache._tcp.cache-oxicache-eu-1a.prod.svc.cluster.local
_oxicache._tcp.cache-oxicache-eu-1b.prod.svc.cluster.local
```

- Set `OXICACHE_ZONE` in client pods, such as with one Deployment for each zone: it is the zone they use
  while that is up. Otherwise it is the first that they list.
- For clients over HTTP, set `http.enabled` and list the pods: `cache-oxicache-eu-1a-0` is at
  `cache-oxicache-eu-1a-0.cache-oxicache-eu-1a.prod.svc.cluster.local:4434`.
- With `tls.existingSecret`, clients expect a certificate for that name. A wildcard covers one zone, so list
  one for each: `*.cache-oxicache-eu-1a.prod.svc.cluster.local`.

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
- **The log.** With Kafka, servers read from the broker in their own zone if it is
  [set up for that](../../README.md#the-invalidation-log). The first server that starts creates the streams or
  topics, with `log.replicas` replicas: for a single broker, set that to 1. Releases that use the same brokers
  need a `log.prefix` each, or they delete each other's keys.
- **More servers.** `replicas` can change at any time. The keys that move to another server are missed
  once, in all zones at the same time.
- **Fewer servers.** With a log, take servers away whenever you like. Without one, wait first for about as long
  as your entries live after you have added some: the others still have what they held before, and clients
  would read those old values.
- **More zones.** A new zone starts empty, and only its own clients fill it.
- **A zone without pods.** One that has none left with an address (scaled to 0, or all of its nodes gone)
  leaves DNS. Its clients go on in another zone as if its servers were down, and return once they are back.
- **Snapshots** need a log if there is more than one server, and the chart refuses `snapshot.enabled`
  otherwise. Kubernetes does not let `helm upgrade` change a StatefulSet's volumes. To change
  `snapshot.enabled`, `size` or `storageClass` on a release, first delete its StatefulSets, and with them the
  pods, the volumes and the cache: `kubectl delete statefulset -l app.kubernetes.io/instance=cache`. The
  upgrade makes them anew. `helm uninstall` deletes the volumes too, so that no later release starts with an
  old cache.
- **A new certificate** in the Secret is used once the pods are replaced, as in an upgrade.

## Upgrades

`helm upgrade` restarts the servers one after another in each zone, and all zones at once. While one is away
the others of the zone have its keys.

A pod is ready only 45 s after it listens, and until then neither an upgrade nor a drain of a node takes the
next one of its zone. Clients need that long to find that it is back: they look every 15 s, and the cluster's
DNS may give the pod's old address for 30 s. They use it as soon as they find it, ready or not.

```sh
helm upgrade cache charts/oxicache --reuse-values --set image.tag=0.2.0
```

- **What it costs.** While a server is away the others start without its share of the zone's keys, so that is
  missed as far as clients ask for it: a third of the keys with 3 servers, a tenth with 10. With
  `snapshot.enabled` a server comes back with what it had, less what changed meanwhile. Without, it comes
  back empty, and its share is missed once more.
- **One server in a zone** has no other to take its keys. As all zones restart at once, no zone is up while
  they do, and calls fail. Keep at least the two in each that are the default. The same happens with a `min_up`
  of the clients as high as `replicas`.
- **`--wait`** waits for all of them: give it a `--timeout` of about a minute for each server of a zone.
- **What must not be mixed.** If the release notes say that the protocol or the log has changed, old and
  new servers cannot run side by side. Then stop them all, wait until no pod is left, and start again
  with a new log:

  ```sh
  helm upgrade cache charts/oxicache --reuse-values --set replicas=0
  ```

  ```sh
  helm upgrade cache charts/oxicache --reuse-values --set replicas=3 --set image.tag=0.3.0 --set log.prefix=oxicache2
  ```

- **Another log** goes the same way: a new `log.prefix`, or a `log.url` with the brokers of another cluster. In
  an ordinary upgrade servers with the old and with the new one run side by side. They do not hear of each
  other's changes, and keep old values.
- **A new token.** A server takes one token and a client has one. Upgrade the release, delete all of its pods at
  once, and restart the clients with the new token. Until then their calls fail.

  With a log you can also leave the pods to the upgrade, which replaces them one after another (with
  `token.existingSecret`, `kubectl rollout restart` does). Meanwhile clients with the old token go on with the
  servers that still take it, and clients with the new one start with those that take that. Restart the clients
  after the first pods are replaced, since one that every server refuses does not start, and before the last ones
  are, since nothing takes the old token then. The servers that a side has left get all of its load, and
  counters, rate limits and locks are each side's own until all is done.

  Without a log this is not possible: clients with the new token do not start while a server still has the old
  one. Those would not hear of each other's changes, and clients would read old values.
