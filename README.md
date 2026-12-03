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
docker run -p 8888:8888 -p 8889:8889 -e "GRPC_LISTEN_HOST=0.0.0.0" -e "GRPC_API_PORT=8888" -e "HTTP_API_PORT=8889" -e "CHAIN_GRPC_ENDPOINT=api.iotex.one:443" -e "DB_DRIVER=postgres" -e "DB_HOST=x.x.x.x" -e "DB_PORT=5432" -e "DB_USER=user" -e "DB_PASSWORD=password" -e "DB_NAME=dbname" iotexproject/iotex-analyser-api
```
* Note: Please change your database config in command 
* `GRPC_LISTEN_HOST=0.0.0.0` is only there so the published gRPC port works in this trial run; the native gRPC port has no authentication, so see "Access control and limits" before exposing it.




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
  The counters are bounded (`rateLimit.maxTrackedKeys`, default 100000). A counter is only dropped once its windows have expired, so an identity that has used up its quota is never reset by other identities arriving. When the table is full of live counters, further new keys share one overflow counter that is limited like any other key (so, while the table is full, new identities as a group get one quota per window).
* **Concurrency cap.** At most `rateLimit.maxConcurrent` (default 64) requests from non-whitelisted callers, or to the unauthenticated endpoints, run at the same time; the rest receive `503` with `Retry-After`. It does not depend on the caller's identity or address. Whitelisted issuers are not affected; a negative value disables it.
* **GraphQL requests.** `/graphql` accepts bodies of up to `graphql.maxBodyBytes` (default 64 KiB) and operations with up to `graphql.maxRootFields` (default 10) root fields, counting aliases and expanded fragments. Before execution the query is analysed in time linear in its size: each fragment is analysed once, a spread of an undefined fragment or a fragment cycle is an error, and `graphql.maxNodes` (default 10000) bounds the selections visited. Names longer than 512 characters, numbers longer than 64 and string literals longer than 8 KiB are rejected. Anything over a limit, and any query that does not parse, gets `400` and is not executed. `OPTIONS /graphql` returns `204` directly and counts toward the IP quota and the concurrency cap.
* **Page size.** `pagination.maxPageSize` (default 5000) is the most rows one request returns; larger `first`/`limit`/`size` values are clamped to it. Endpoints with a tighter built-in ceiling keep it, and never exceed this maximum.
* **Errors.** Failures that are not deliberate client errors (invalid argument, not found, ...) are returned as `Internal: internal error`; details are logged server side.
* **Native gRPC.** The native gRPC port (8888) has **no JWT check and no rate limit**, so by default it listens on `127.0.0.1` only (`server.grpcListenHost`) with reflection off (`server.grpcDisableReflection: true`); the GraphQL gateway connects to it over loopback. A deployment that must serve gRPC to other hosts has to opt in explicitly, e.g. `GRPC_LISTEN_HOST=0.0.0.0` (and `GRPC_DISABLE_REFLECTION=false` if reflection is wanted) and must put its own access control in front of the port. When running in a container and publishing `-p 8888:8888`, set `GRPC_LISTEN_HOST=0.0.0.0` as well, otherwise the published port cannot reach the server. Boolean environment variables override YAML in both directions (`false` included).

## License
This project is licensed under the [Apache License 2.0](LICENSE).
