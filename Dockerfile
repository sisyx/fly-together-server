FROM golang:1.23-alpine AS build

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY main.go ./
COPY internal ./internal
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /server .

FROM alpine:3.21
COPY --from=build /server /server
ENV PORT=3001 DATA_DIR=/data
EXPOSE 3001
CMD ["/server"]
