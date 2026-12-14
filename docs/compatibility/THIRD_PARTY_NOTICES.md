# Third-party notices

The release builder appends the locked Cargo package inventory and the license and notice files distributed with those crates. Each release image and binary archive carries the resulting `THIRD_PARTY_NOTICES`.

Runnel ships no converted Airbyte connector manifests.

## Airbyte declarative component schema and CDK semantics

The runtime implements declarative component semantics from the Python CDK. The following upstream notice accompanies those components and the embedded schema. The schema is embedded only in a build with the `airbyte-import` feature; a build without it carries neither schema file. The notice stays here for the files that remain in the repository and for the component semantics the runtime implements.

The current pinned files are the YAML copy
`runnel/core/schema/airbyte-cdk-v7.45.0-declarative-component-schema.yaml` and the
generated JSON copy `runnel/core/schema/airbyte-cdk-v7.45.0-declarative-component-schema.json`.
Both are copied from `airbytehq/airbyte-python-cdk` commit
`fd9e6c221f30e7b513428f22db87331275459799`, path
`airbyte_cdk/sources/declarative/declarative_component_schema.yaml`; the JSON copy is
that file's generated JSON form. Their SHA-256 digests are
`6c226d63180131ec7b543fa038a85e07a68b79aeeb64b39e50b652bfcedace35` (YAML) and
`ce9840ec252edf04a6ed9dd733b8635610ffc547775b106da1ef6bbc25174357` (JSON).
The upstream `LICENSE.txt` at that commit was checked on 2026-11-01 and retains
the MIT notice below.

The historical file `airbyte-cdk-v7.32.0-declarative-component-schema.yaml` is copied
from `airbytehq/airbyte-python-cdk` commit
`d51a6d9de0f6c5f8ae1c6a1cdbe4a0ddc97cd743`, path
`airbyte_cdk/sources/declarative/declarative_component_schema.yaml`. Its SHA-256
is `e81e373ef09f26604e266507c9777037827abc10f6cbb9d8adcc2a6d5163ef8c`.

The upstream CDK's `LICENSE.txt` at that commit grants the MIT License. The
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
