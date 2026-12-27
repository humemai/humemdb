# ghcr.io/humemai/humemdb: `humemdb serve` without Python. Nothing is compiled here: the context holds the
# programs of the release, linux/amd64/ and linux/arm64/, as scripts/image-context.sh makes it. No RUN, so
# that one machine builds the image of both platforms without emulation.

# glibc and libstdc++, no shell; `nonroot` is the user 65532
FROM gcr.io/distroless/cc-debian13:nonroot@sha256:147226966a55b5d45e282d5c504872f2b0abcc2ef2a3a7eba44f8e175f872bdd
ARG TARGETPLATFORM
LABEL org.opencontainers.image.source="https://github.com/humemai/humemdb" \
      org.opencontainers.image.description="humemdb serve: HTTP and MCP over one HumemDB file"
COPY ${TARGETPLATFORM}/humemdb /usr/local/bin/humemdb
COPY ${TARGETPLATFORM}/LICENSE /usr/share/doc/humemdb/LICENSE
COPY ${TARGETPLATFORM}/third-party-licenses /usr/share/doc/humemdb/third-party-licenses
# a new volume takes the owner of this folder, so that the server can write to it
COPY --chown=65532:65532 data /data
WORKDIR /data
VOLUME /data
EXPOSE 8080
# 0.0.0.0 inside the container, since a published port reaches nothing else. Exec form: SIGTERM reaches
# the server. What follows the image name replaces the file, and may add options.
ENTRYPOINT ["/usr/local/bin/humemdb", "serve", "--listen", "0.0.0.0:8080"]
CMD ["/data/memory.db"]
