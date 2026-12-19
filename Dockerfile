# syntax=docker/dockerfile:1
FROM --platform=$BUILDPLATFORM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download && go mod verify
COPY . .
ARG TARGETOS
ARG TARGETARCH
RUN CGO_ENABLED=0 GOOS="$TARGETOS" GOARCH="$TARGETARCH" go build -trimpath -o /out/ ./cmd/worker ./cmd/gateway \
 && mkdir /journal && chown 65532:65532 /journal && chmod 0700 /journal

FROM scratch AS runtime
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
USER 65532:65532

FROM runtime AS gateway
COPY --from=build --chown=65532:65532 /journal/ /journal/
COPY --from=build /out/gateway /gateway
EXPOSE 8081
ENTRYPOINT ["/gateway"]

FROM runtime AS worker
COPY --from=build --chown=65532:65532 /journal/ /journal/
COPY --from=build /out/worker /worker
ENV LOOP_JOURNAL=/journal/dispatch.db
EXPOSE 8080
ENTRYPOINT ["/worker"]
