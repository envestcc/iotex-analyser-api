[![Build Status](https://github.com/iotexproject/iotex-analyser-api.svg?branch=main)](https://travis-ci.org/iotexproject/iotex-analyser-api)

# Overview
Analytics is an application built upon IoTeX core API which extracts data from IoTeX blockchain and reindexes them for applications to use via a GraphQL web interface.

API Documents : https://analyser-api.iotex.io/docs

GraphQL Playground: https://analyser-api.iotex.io/graphql

## Build from Code

Install Google protocol buffers compiler [protoc](https://github.com/protocolbuffers/protobuf) 

***install required protoc plugins***: 
```
go install github.com/ysugimoto/grpc-graphql-gateway/protoc-gen-graphql/...
go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.26
go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.1
go install github.com/grpc-ecosystem/grpc-gateway/v2/protoc-gen-grpc-gateway@v2.4
go install github.com/pseudomuto/protoc-gen-doc/cmd/protoc-gen-doc@latest
```

Compiling protocol buffers and generate Go code, Only when you modified proto file.
```
make proto
```

Build Server
```
make
```

## Docker Quick Start

API service depends on [iotex-analyser](https://github.com/iotexproject/iotex-analyser). You need to use docker start `iotex-analyser` before that.

```
docker run -p 8888:8888 -p 8889:8889 -e "GRPC_API_PORT=8888" -e "HTTP_API_PORT=8889" -e "CHAIN_GRPC_ENDPOINT=api.iotex.one:443" -e "DB_DRIVER=postgres" -e "DB_HOST=x.x.x.x" -e "DB_PORT=5432" -e "DB_USER=user" -e "DB_PASSWORD=password" -e "DB_NAME=dbname" iotexproject/iotex-analyser-api
```
* Note: Please change your database config in command 




API supports gRPC,RESTful HTTP and GraphQL

```sh
curl -g "http://localhost:8889/graphql" -d '
{
  GetActionsByAddress(address: "io14u5d66rt465ykm7t2847qllj0reml27q30kr75") {
    count
    results{
      actHash
      amount
    }
  }
}'

curl -g "http://localhost:8889/api.ActionsService.GetActionsByAddress" -d '
{
  "address": "io14u5d66rt465ykm7t2847qllj0reml27q30kr75"
}'

grpcurl -plaintext -d '{"address": "io14u5d66rt465ykm7t2847qllj0reml27q30kr75"}' 127.0.0.1:8888 api.ActionsService.GetActionsByAddress
```

GraphQL Playground Support

http://localhost:8889/graphql

## Access control and limits

* **Authentication.** REST and GraphQL calls carry `Authorization: Bearer <JWT>`. The JWT is signed with the caller's own IoTeX key and its issuer is the caller's identity. `VoteByHeight`, `BucketByID` and `Erc20TokenBalanceByHeight` do not need a token. `GET /graphql` without a `query` parameter shows the playground; a `GET` with `query=` and every `POST` need a token.
* **Rate limiting.** Requests are counted per issuer address (`rateLimit.issuerPerMinute`, default 5/minute; whitelisted issuers are exempt). An optional per-client-IP quota (`rateLimit.ipEnabled`, `ipPerMinute` default 120/minute) also covers the unauthenticated endpoints and `/graphql`. It is **off by default**.
  **Before turning `rateLimit.ipEnabled` on, the nginx in front of this service must be configured with `set_real_ip_from <trusted proxy ranges>` and `real_ip_header CF-Connecting-IP`, and must set `proxy_set_header X-Real-IP $remote_addr;`.** Without that, every request appears to come from the proxy and shares a single quota. The service trusts the configured header (`rateLimit.ipHeader`, default `X-Real-IP`), so the HTTP port must only be reachable through that proxy.
* **Page size.** `pagination.maxPageSize` (default 5000) is the most rows one request returns; larger `first`/`limit`/`size` values are clamped to it.
* **Errors.** Failures that are not deliberate client errors (invalid argument, not found, ...) are returned as `Internal: internal error`; details are logged server side.
* **Native gRPC.** `server.grpcListenHost` (default: all interfaces) and `server.grpcDisableReflection` (default: `false`, i.e. reflection on) control the gRPC listener. Production deployments should use `127.0.0.1` and `grpcDisableReflection: true`. See `config.yml`.

## License
This project is licensed under the [Apache License 2.0](LICENSE).
