# Package a static Linux x86_64 binary. The worker runs it directly on the host.
FROM scratch
COPY --chmod=0755 target/x86_64-unknown-linux-musl/release/trigger /trigger
ENTRYPOINT ["/trigger"]
