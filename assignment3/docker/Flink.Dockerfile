# Source: paulavrahami/kafka-python-lesson @ fe0271c (iceberg_workshop), copied unchanged.
# Same pinned runtime and connector versions as notebook 02.
# Google-hosted Central mirror: https://docs.cloud.google.com/docs/buildpacks/java
# A same-source SHA-1 is a repository consistency check, not independent authenticity.
FROM flink:1.20.3-scala_2.12-java17@sha256:6a2b771c073b523e43d72b46e338ce6cef25e969965444f6afe1b0bb15fa9772

USER root
# Keep TLS verification and bounded transient retries; do not retry HTTP 429.
# Only a complete JAR with a valid matching sidecar is moved into /lib.
RUN set -eu; \
    fetch() { \
      wget -nv --server-response --tries=2 --waitretry=3 --timeout=30 --retry-connrefused \
        --retry-on-http-error=500,502,503,504 -O "$2" "$1"; \
    }; \
    download() { \
      artifact="$1"; \
      destination="/opt/flink/lib/${artifact##*/}"; \
      for central in https://maven-central.storage-download.googleapis.com/maven2 https://repo.maven.apache.org/maven2; do \
        if fetch "${central}/${artifact}" "${destination}.part" && \
           fetch "${central}/${artifact}.sha1" "${destination}.sha1.part"; then \
          expected_sha1="$(tr -d '[:space:]' < "${destination}.sha1.part")"; \
          if printf '%s\n' "$expected_sha1" | grep -Eq '^[0-9a-fA-F]{40}$'; then \
            if printf '%s  %s\n' "$expected_sha1" "${destination}.part" | sha1sum -c -; then \
              mv "${destination}.part" "${destination}"; \
              rm -f "${destination}.sha1.part"; \
              return 0; \
            fi; \
          else \
            printf 'Invalid SHA-1 sidecar for %s from %s\n' "$artifact" "$central" >&2; \
          fi; \
        fi; \
        rm -f "${destination}.part" "${destination}.sha1.part"; \
      done; \
      printf 'Unable to download and verify the Maven artifact: %s\n' "$artifact" >&2; \
      return 1; \
    }; \
    mkdir -p /opt/flink/var/checkpoints /opt/flink/var/savepoints; \
    download org/apache/flink/flink-sql-connector-kafka/3.4.0-1.20/flink-sql-connector-kafka-3.4.0-1.20.jar; \
    download org/apache/iceberg/iceberg-flink-runtime-1.20/1.9.2/iceberg-flink-runtime-1.20-1.9.2.jar; \
    download org/apache/iceberg/iceberg-aws-bundle/1.9.2/iceberg-aws-bundle-1.9.2.jar; \
    download org/apache/hadoop/hadoop-client-api/3.4.1/hadoop-client-api-3.4.1.jar; \
    download org/apache/hadoop/hadoop-client-runtime/3.4.1/hadoop-client-runtime-3.4.1.jar; \
    chown -R flink:flink /opt/flink/var
USER flink
