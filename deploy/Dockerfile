FROM rust:1.98.1-slim-bookworm@sha256:ff521445a372125ed4f76e1453a1f8098f2d05332d1601d30db1c1f62757e730 AS builder
ENV RUSTUP_TOOLCHAIN=1.98.1
WORKDIR /workspace
RUN apt-get update && apt-get install --yes --no-install-recommends python3 \
    && rm -rf /var/lib/apt/lists/*
COPY . .
ARG RUNNEL_FEATURES=
ARG RUNNEL_OPS_FEATURES=
RUN sha256sum --check sources/image-manifest-allowlist.sha256 \
    && deploy/build-binaries.sh /out/bin
RUN mkdir -p /out/docs /out/manifests \
    && cp LICENSE NOTICE /out/docs/ \
    && python3 deploy/third-party-notices.py > /out/docs/THIRD_PARTY_NOTICES \
    && while read -r digest path; do \
        case "$digest" in ''|'#'*) continue ;; esac; \
        name="$(basename "$(dirname "$(dirname "$path")")")"; \
        cp "$path" "/out/manifests/$name.yaml" || exit 1; \
    done < sources/image-manifest-allowlist.sha256

FROM debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e AS base
RUN apt-get update && apt-get install --yes --no-install-recommends ca-certificates passwd tini \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 65532 runnel \
    && useradd --uid 65532 --gid runnel --home-dir /home/runnel --create-home runnel
COPY --from=builder /out/bin/ /usr/local/bin/
COPY --from=builder /out/docs/ /usr/share/doc/runnel/
COPY --from=builder /out/manifests/ /usr/share/runnel/manifests/
LABEL org.opencontainers.image.licenses="Apache-2.0"
WORKDIR /home/runnel
USER runnel

FROM base AS ops
LABEL org.opencontainers.image.title="Runnel operations"
ENTRYPOINT ["/usr/bin/tini", "--", "/usr/local/bin/runnel-ops"]

FROM base AS runtime
LABEL org.opencontainers.image.title="Runnel"
ENTRYPOINT ["/usr/bin/tini", "--", "/usr/local/bin/runnel"]
