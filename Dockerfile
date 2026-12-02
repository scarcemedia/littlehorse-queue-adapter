FROM --platform=$BUILDPLATFORM golang:1.27.4-bookworm@sha256:ce59b41415e2524ae99926fe1f37ce48ba8c194dcbd2a56a65436cdcefa2bd34 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY *.go ./
ARG TARGETOS
ARG TARGETARCH
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath -ldflags="-s -w" -o /out/littlehorse-queue-adapter .
COPY packaging/collect-go-licenses.sh packaging/go-licenses.txt ./packaging/
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    bash packaging/collect-go-licenses.sh packaging/go-licenses.txt /out/go-licenses

FROM gcr.io/distroless/static-debian13:nonroot@sha256:8ce6dd87e9823c5b48dcfb2c8604714ccb351ce59607327bcc4957448da279b5
ENV HOME=/home/nonroot
COPY --from=build /out/littlehorse-queue-adapter /littlehorse-queue-adapter
COPY LICENSE /usr/share/doc/littlehorse-queue-adapter/LICENSE
COPY --from=build /out/go-licenses/ /usr/share/doc/littlehorse-queue-adapter/third-party/
# Unicode 17 tables in Go, x/net and x/text; pinned from https://www.unicode.org/license.txt.
COPY packaging/Unicode-17.0.0-LICENSE.txt /usr/share/doc/littlehorse-queue-adapter/third-party/unicode@17.0.0/LICENSE
USER 65532:65532
EXPOSE 8080
ENTRYPOINT ["/littlehorse-queue-adapter"]
CMD ["-config", "/etc/adapter/config.json"]
