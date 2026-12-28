# Built by GoReleaser from the binaries of the release: nothing is compiled here.
FROM gcr.io/distroless/static-debian13:nonroot@sha256:8ce6dd87e9823c5b48dcfb2c8604714ccb351ce59607327bcc4957448da279b5
ARG TARGETPLATFORM
COPY $TARGETPLATFORM/pipberry $TARGETPLATFORM/pipberry-verify /usr/bin/
EXPOSE 9090
ENTRYPOINT ["/usr/bin/pipberry"]
CMD ["help"]
