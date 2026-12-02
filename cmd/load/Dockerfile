FROM golang:1.22.12-alpine AS build
WORKDIR /src
COPY cmd/load/main.go .
RUN CGO_ENABLED=0 go build -o /load main.go
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /load /load
ENTRYPOINT ["/load"]
