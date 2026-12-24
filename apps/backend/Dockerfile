FROM golang:1.27.5-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN --mount=type=cache,target=/root/.cache/go-build CGO_ENABLED=0 go build -p 3 -trimpath -ldflags='-s -w' -o /agentplatform ./cmd/agentplatform

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /agentplatform /agentplatform
ENTRYPOINT ["/agentplatform"]
