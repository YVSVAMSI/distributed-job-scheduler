FROM golang:1.27 AS build
WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download
COPY *.go schema.sql ./
COPY rpc ./rpc
RUN CGO_ENABLED=0 go build -trimpath -o /scheduler .
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /scheduler /scheduler
ENTRYPOINT ["/scheduler"]
