ARG BUILDER_IMAGE=registry.access.redhat.com/ubi9/python-312:latest

FROM ${BUILDER_IMAGE} AS builder

USER 0
WORKDIR /opt/app-root/src

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

# Konflux hermetic builds override BUILDER_IMAGE to uv-builder-rhel9, which
# already ships uv and has no pip3.12. The default UBI Python image still
# needs the pip install. Do not reach PyPI when uv is already on PATH.
RUN (command -v uv >/dev/null 2>&1 || pip3.12 install --no-cache-dir uv==0.12.3) \
    && [ -f /usr/local/bin/uv ] || ln -s "$(command -v uv)" /usr/local/bin/uv

COPY pyproject.toml requirements.txt uv.lock README.md alembic.ini ./
COPY src/ ./src/

# Hermetic Konflux / local Hermeto: PIP_FIND_LINKS points at prefetched sdists.
# uv.lock records platform wheels; do not use it (or any binary) offline.
# Networked builds keep uv sync --frozen.
RUN if [ -n "${PIP_FIND_LINKS:-}" ]; then \
        rm -f uv.lock && \
        uv venv && \
        UV_PYTHON_DOWNLOADS=never uv pip install \
            --offline \
            --no-index \
            --no-cache \
            --find-links "${PIP_FIND_LINKS}" \
            --no-binary ':all:' \
            --requirements ./requirements.txt && \
        UV_PYTHON_DOWNLOADS=never uv pip install \
            --offline \
            --no-index \
            --no-cache \
            --find-links "${PIP_FIND_LINKS}" \
            --no-binary ':all:' \
            --no-deps \
            ./src/execution_plane_client \
            .; \
    else \
        uv sync --frozen --no-dev --no-editable; \
    fi

FROM registry.access.redhat.com/ubi9/ubi-minimal:latest@sha256:86638b0af48c43458a1f8ea850d0847137359b95d0db1615672affd49bf4e88b AS runtime

ARG PRODUCT_VERSION="2026.8"
ARG RELEASE="1"
ARG SOURCE_COMMIT=""

USER 0

RUN microdnf --disableplugin=subscription-manager install --setopt=install_weak_deps=0 --nodocs -y python3.12 python3.12-pip python3.12-cffi \
    && microdnf clean all

RUN microdnf --disableplugin=subscription-manager upgrade -y glibc libxml2 sqlite-libs shadow-utils \
    && microdnf clean all

RUN alternatives --install /usr/bin/python3 python3 /usr/bin/python3.12 1

WORKDIR /opt/app-root/src
COPY LICENSE /licenses/LICENSE
# AAP-99675: ship the execution-target dispatcher RBAC (install pre-req) inside
# the image so installers can extract the manifest matching this build, e.g.:
#   podman create $IMG && podman cp <cid>:/manifests/execution-target-rbac.yaml -
COPY deploy/kubernetes/execution-target/rbac.yaml /manifests/execution-target-rbac.yaml
COPY --from=builder /opt/app-root/src/alembic.ini ./alembic.ini
COPY --from=builder /opt/app-root/src/src/execution_plane/migrations ./src/execution_plane/migrations
COPY --from=builder /opt/app-root/src/.venv /opt/app-root/src/.venv
COPY --from=builder /opt/app-root/src/alembic.ini /opt/app-root/src/alembic.ini
COPY --from=builder /opt/app-root/src/src /opt/app-root/src/src

ENV PATH="/opt/app-root/src/.venv/bin:/opt/app-root/bin:$PATH" \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

RUN chown -R 1001:0 /opt/app-root && chmod -R g=u /opt/app-root

USER 1001

CMD ["python3", "-m", "execution_plane.worker"]

ENV DESCRIPTION="Red Hat Ansible Automation Orchestrator" \
    container=oci

LABEL com.redhat.component="ansible-automation-orchestrator-execution-plane-container" \
      name="ansible-automation-platform/automation-orchestrator-execution-plane-rhel9" \
      version="${PRODUCT_VERSION}" \
      release="${RELEASE}" \
      cpe="cpe:/a:redhat:ansible_automation_orchestrator:2026.8::el9" \
      summary="${DESCRIPTION}" \
      io.openshift.tags="automation,ansible,orchestrator" \
      io.k8s.display-name="automation-orchestrator-execution-plane-rhel9" \
      io.k8s.description="${DESCRIPTION}" \
      maintainer="Ansible Automation Platform Productization Team" \
      description="${DESCRIPTION}" \
      vendor="Red Hat, Inc." \
      vcs-ref="${SOURCE_COMMIT}" \
      org.opencontainers.image.version="${PRODUCT_VERSION}" \
      org.opencontainers.image.revision="${SOURCE_COMMIT}"
