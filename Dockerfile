FROM golang:1-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG VERSION=dev
RUN CGO_ENABLED=0 go build -trimpath -ldflags "-s -w -X portpool/internal/protocol.Version=$VERSION" -o /portpool .

FROM alpine:3
RUN apk add --no-cache ca-certificates
COPY --from=build /portpool /usr/local/bin/portpool
VOLUME /etc/portpool
ENTRYPOINT ["portpool"]
CMD ["help"]
