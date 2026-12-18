# Source template provenance and licensing

## Current PokeAPI template

`sources/pokeapi/0.1.0/manifest.yaml` is a Runnel manifest (`api_version: runnel/v1`,
`kind: manifest`) written against the public PokeAPI v2 documentation
(<https://pokeapi.co/docs/v2>, resource lists and pagination). It lists the Pokémon
through bounded offset pagination and declares each entry's name and resource URL.
Its `version` is the version of this manifest. On 2026-11-30 it replaced an earlier
file in another format, whose independent authorship an audit disputed.

The manifest schema (`runnel/v1`) and the component semantics are Runnel's own and are
written in this repository. Do not copy or package third-party connector manifests or
code in Runnel distributions without legal approval.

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
- Do not copy third-party connector code, source manifests, tests, or generated
  connector artifacts unless a license review explicitly approves that use.
- Record the provider documentation and access date for each template.
- Keep credentials out of templates; use Runnel secret references at runtime.
- Avoid branding that suggests endorsement by the provider or by any third party.
