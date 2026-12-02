FROM golang:1.22.12-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
COPY vendor ./vendor
COPY main.go ./
RUN CGO_ENABLED=0 go build -mod=vendor -trimpath -ldflags="-s -w" -o /service .
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /service /service
USER 65532:65532
EXPOSE 8080 6060
ENTRYPOINT ["/service"]
