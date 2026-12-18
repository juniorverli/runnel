# Third-party notices

The release builder appends the locked Cargo package inventory and the license and notice files distributed with those crates. Each release image and binary archive carries the resulting `THIRD_PARTY_NOTICES`.

## GTFS Realtime message definition

`sources/gtfs-realtime/gtfs-realtime.proto` is copied unchanged from the public `google/transit`
repository, path `gtfs-realtime/proto/gtfs-realtime.proto`
(`https://raw.githubusercontent.com/google/transit/master/gtfs-realtime/proto/gtfs-realtime.proto`).
Its SHA-256 digest is `8feff2c5499e0ff08777e203e49ef702e07be0a8376b8bb2126add311a709299`. The file
is licensed under the Apache License, Version 2.0, and carries the notice "Copyright 2015 The GTFS
Specifications Authors". The serialized descriptor `sources/gtfs-realtime/<version>/gtfs-realtime.pb` is built
from it with `protoc` and carries the same licence.
