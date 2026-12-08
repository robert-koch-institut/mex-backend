# syntax=docker/dockerfile:1@sha256:572cebbc2b15e6f84c077742952674889cb63cd5e9b80abdffcbe587b6f19183

# Dex with the MEx login theme. Only the web assets are baked in: the dex
# config is environment-specific and mounted at runtime (see compose.yaml).
FROM ghcr.io/dexidp/dex:v2.42.0@sha256:1b4a6eee8550240b0faedad04d984ca939513650e1d9bd423502c67355e3822f

LABEL org.opencontainers.image.authors="mex@rki.de"
LABEL org.opencontainers.image.base.name="ghcr.io/dexidp/dex"
LABEL org.opencontainers.image.description="Dex identity provider with the MEx login theme."
LABEL org.opencontainers.image.licenses="Apache-2.0 AND MIT"
LABEL org.opencontainers.image.source="https://github.com/robert-koch-institut/mex-backend"
LABEL org.opencontainers.image.url="https://github.com/robert-koch-institut/mex-backend"
LABEL org.opencontainers.image.vendor="robert-koch-institut"

# clear labels inherited from the dex image, they describe upstream's build
LABEL org.opencontainers.image.created=""
LABEL org.opencontainers.image.documentation=""
LABEL org.opencontainers.image.revision=""
LABEL org.opencontainers.image.title=""
LABEL org.opencontainers.image.version=""

USER root

# the upstream image ships no license file; fetch it from the dex tag that
# matches the bundled binary, so it follows base image bumps automatically
RUN set -eu; \
    version="$(dex version | sed -n 's/^Dex Version: //p')"; \
    test -n "${version}"; \
    mkdir -p /licenses/dex; \
    wget -q -O /licenses/dex/LICENSE "https://raw.githubusercontent.com/dexidp/dex/${version}/LICENSE"

# overlay instead of replacing the directories, so dex's other default
# templates (login.html, approval.html, device.html, ...) stay in place
COPY assets/raw-data/dex/web/themes/mex/ /srv/dex/web/themes/mex/
COPY assets/raw-data/dex/web/templates/ /srv/dex/web/templates/

USER 1001:1001
