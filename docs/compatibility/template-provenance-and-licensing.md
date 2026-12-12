# Source template provenance and licensing

## Current PokeAPI template

`sources/pokeapi/manifest.yaml` is a Runnel manifest (`api_version: runnel/v1`,
`kind: manifest`) written against the public PokeAPI v2 documentation
(<https://pokeapi.co/docs/v2>, resource lists and pagination). It lists the Pokémon
through bounded offset pagination and declares each entry's name and resource URL.
Its `version` is the version of this manifest. On 2026-11-30 it replaced an earlier
file in another format, whose independent authorship an audit disputed.

The pinned declarative component schema, Airbyte CDK v7.45.0, comes from
`airbytehq/airbyte-python-cdk` at commit
`fd9e6c221f30e7b513428f22db87331275459799`. That exact revision's
`LICENSE.txt` grants MIT rights, and its notice is retained in
[`THIRD_PARTY_NOTICES.md`](THIRD_PARTY_NOTICES.md). Airbyte's current public
connector files are generally ELv2; do not copy or package connector manifests
or code in Runnel distributions without legal approval. See Airbyte's
[licensing policy](https://github.com/airbytehq/airbyte/blob/master/docs/community/licenses/README.md)
and [license FAQ](https://github.com/airbytehq/airbyte/blob/master/docs/community/licenses/license-faq.md).

PokeAPI's API documentation says no authentication is required and asks clients
to cache resources and follow its fair-use policy. API availability does not by
itself grant rights to redistribute Pokémon data, artwork, or marks. Review the
[API documentation](https://pokeapi.co/docs/v2), its linked terms, and relevant
rights before shipping a product or redistributing extracted data. The
PokeAPI code repository has a separate license and trademark notice; Runnel
does not copy that server code.

This is an engineering provenance record, not legal advice or clearance. Before
distribution, review the exact templates, package contents, attribution, data
rights, and product use with counsel. Repeat this review for each new source
template; public API availability and a permissive connector-file license are
not interchangeable.

## Source template rules

- Author each template against the source provider's documented HTTP contract.
- Do not copy Airbyte connector code, source manifests, tests, or generated
  connector artifacts unless a license review explicitly approves that use.
- Record the provider documentation and access date for each template.
- Keep credentials out of templates; use Runnel secret references at runtime.
- Preserve Airbyte's MIT notice for the pinned schema and avoid branding that
  suggests Airbyte endorsement.
