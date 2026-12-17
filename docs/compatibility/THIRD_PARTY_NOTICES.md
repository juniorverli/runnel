# Third-party notices

The release builder appends the locked Cargo package inventory and the license and notice files distributed with those crates. Each release image and binary archive carries the resulting `THIRD_PARTY_NOTICES`.

Runnel ships no converted Airbyte connector manifests.

## Airbyte declarative component schema and CDK semantics

The runtime implements declarative component semantics from the Python CDK. The following upstream notice accompanies those components. The repository no longer carries a copy of the CDK's component schema; the notice stays here for the component semantics the runtime implements.

The semantics follow `airbytehq/airbyte-python-cdk` commit
`fd9e6c221f30e7b513428f22db87331275459799`. The upstream `LICENSE.txt` at that commit was checked
on 2026-11-01 and retains the MIT notice below.

The upstream CDK's `LICENSE.txt` grants the MIT License. The
following notice is retained as required:

> Copyright (c) 2020 Airbyte
>
> Permission is hereby granted, free of charge, to any person obtaining a copy
> of this software and associated documentation files (the "Software"), to deal
> in the Software without restriction, including without limitation the rights
> to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
> copies of the Software, and to permit persons to whom the Software is
> furnished to do so, subject to the following conditions:
>
> The above copyright notice and this permission notice shall be included in all
> copies or substantial portions of the Software.
>
> THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
> IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
> FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
> AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
> LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
> OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
> SOFTWARE.

## GTFS Realtime message definition

`sources/gtfs-realtime/gtfs-realtime.proto` is copied unchanged from the public `google/transit`
repository, path `gtfs-realtime/proto/gtfs-realtime.proto`
(`https://raw.githubusercontent.com/google/transit/master/gtfs-realtime/proto/gtfs-realtime.proto`).
Its SHA-256 digest is `8feff2c5499e0ff08777e203e49ef702e07be0a8376b8bb2126add311a709299`. The file
is licensed under the Apache License, Version 2.0, and carries the notice "Copyright 2015 The GTFS
Specifications Authors". The serialized descriptor `sources/gtfs-realtime/gtfs-realtime.pb` is built
from it with `protoc` and carries the same licence.
