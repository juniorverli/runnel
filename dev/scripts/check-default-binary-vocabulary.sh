#!/usr/bin/env bash
# Proves that a binary built without the `airbyte-import` feature does not carry the name of the
# Airbyte declarative format, apart from the places the allow-list below names.
#
#   dev/scripts/check-default-binary-vocabulary.sh <path-to-binary> [<path-to-binary> ...]
#
# The script runs `strings` on each binary and fails when "airbyte" (any case) remains in the text
# once every allowed phrase has been removed. The text of a Rust binary holds string literals side
# by side without a separator, and the linker may merge the tails of two literals, so an allowed
# phrase is the start of a sentence, never a sentence that ends in a word another literal shares.
# These are allowed:
#
#   - It is the refusal text of a document in the Airbyte declarative format (`RNL-TYPE-NOT-COMPILED`):
#     this build reads Runnel manifests only, and the text says where the conversion is.
#   - It is the refusal text of an importer command (`runnel manifest import --from airbyte`,
#     `runnel state import --from airbyte`), or a registered diagnostic row of the importer, of the
#     overlay or of the maintainer tool that reads Airbyte's connector registry (the families
#     `import`, `overlay` and `catalog`): the vocabulary rules name the format there.
#   - It is the name of the feature, `airbyte-import`, which the refusals tell the reader to enable.
#   - It is the lower-case value name of the `--from` option, `airbyte`, in one of the places the
#     binary carries it: `--from airbyte` in a refusal, the description of the MCP argument, and the
#     value list of the option. The linker places string literals side by side, so the value list
#     shows the name glued to the literal that follows it (`openapi`, `state_file`, the help of the
#     option). Any other lower-case `airbyte`, prose (`uses airbyte directly`) or an identifier
#     (`airbyteConnector`, `runnel_airbyte`), is a finding, and so is every capitalised `Airbyte`
#     outside the refusal texts. If a build orders the literals differently, the check names the
#     context; extend the list below on purpose, with the text it copies.
#
# Anything else that names Airbyte in a default build is a defect: reword it or move it behind the
# feature. The phrases are matched exactly, case included; edit them only together with the Rust text they
# copy (the `RNL-TYPE-NOT-COMPILED` messages in `runnel/core/src/adapters.rs`,
# `runnel/cli/src/commands/manifest/import.rs` and `runnel/cli/src/commands/state.rs`).
#
# Run it on a debug or a release binary built without `airbyte-import`. A build with the feature
# links the importer and fails by design. A binary of the shared feature set is not a default build.
set -euo pipefail

if [[ $# -lt 1 ]]; then
  echo "usage: check-default-binary-vocabulary.sh <path-to-binary> [<path-to-binary> ...]" >&2
  exit 2
fi
command -v strings >/dev/null || { echo "check-default-binary-vocabulary: strings is not installed" >&2; exit 2; }
command -v perl >/dev/null || { echo "check-default-binary-vocabulary: perl is not installed" >&2; exit 2; }

allowed=(
  # The refusal of a document in the Airbyte declarative format (RNL-TYPE-NOT-COMPILED).
  'This document is in the Airbyte declarative format.'
  # The refusals of the importer commands in a build without the feature.
  'the Airbyte importer is not compiled into this build.'
  'The Airbyte state importer is not compiled into this build.'
)

ALLOWED=$(printf '%s\n' "${allowed[@]}")
export ALLOWED

status=0
for binary in "$@"; do
  [[ -f $binary ]] || { echo "check-default-binary-vocabulary: no such file: $binary" >&2; exit 2; }
  found=$(
    strings -a -n 4 "$binary" | perl -ne '
      BEGIN { @allowed = split /\n/, $ENV{ALLOWED}; $joined = 0; }
      s/\b[A-Z][A-Z0-9-]*\t(?:import|overlay|catalog)\t(?:runnel-core|runnel-airbyte|airbyte-catalog)\t.*$//;
      for my $phrase (@allowed) { s/\Q$phrase\E//g; }
      s/(?<![_\/@])airbyte-import(?![-_A-Za-z0-9])//g;
      s/--from airbyte//g;
      s/`airbyte`, or `openapi`//g;
      s/airbyte(?=openapi|state_file|Format of the input|Export format\.)//g;
      # The option value `airbyte` sits in a string table, so the text before and after it is
      # whatever the linker placed beside it. A lower-case `airbyte` between two lower-case
      # letters or digits is such a join; at most three of them are tolerated in one binary,
      # one per place that carries the value. Spaces, punctuation or an upper-case letter around
      # the name make it prose or an identifier, and a further join is a finding.
      s/(?<=[a-z0-9])airbyte(?=[a-z0-9])/++$joined > 3 ? "airbyte" : ""/ge;
      while (/(.{0,50}airbyte.{0,50})/gi) { print "$1\n"; }
    ' | sort | uniq -c | sort -rn
  )
  if [[ -n $found ]]; then
    echo "check-default-binary-vocabulary: $binary names Airbyte outside the allow-list:" >&2
    echo "$found" | head -40 >&2
    status=1
  else
    echo "check-default-binary-vocabulary: $binary: no Airbyte name outside the allow-list"
  fi
done
exit $status
