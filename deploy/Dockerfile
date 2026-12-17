# Build context contains only Linux release binaries. See deploy/build.sh.
ARG BASE_IMAGE=debian:bookworm-slim
FROM ${BASE_IMAGE}
RUN install -d -o 10001 -g 10001 -m 0700 /var/lib/hive
COPY --chmod=0555 hive hive-service /usr/local/bin/
USER 10001:10001
WORKDIR /var/lib/hive
STOPSIGNAL SIGTERM
HEALTHCHECK --interval=15s --timeout=4s --start-period=5s --retries=3 CMD ["/bin/bash","-ec","exec 3<>/dev/tcp/127.0.0.1/9000; printf 'GET /readyz HTTP/1.0\\r\\n\\r\\n' >&3; read -r version code reason <&3; test \"$code\" = 200"]
ENTRYPOINT ["/usr/local/bin/hive-service"]
CMD ["hiveserver2","--admin-listen","127.0.0.1:9000"]
