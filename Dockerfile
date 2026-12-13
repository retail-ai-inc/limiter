FROM golang:1.26 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -o /limiter ./cmd/limiter

FROM scratch
COPY --from=build /limiter /limiter
COPY env.json /etc/limiter/env.json
USER 65532:65532
EXPOSE 9090 9091
ENTRYPOINT ["/limiter"]
CMD ["-config", "/etc/limiter/env.json"]
