# AtlasStore API Reference

Base URL: `http://localhost:8080` (Gateway)

All endpoints require `Authorization: Bearer <token>` header unless using a signed URL.

## Bucket Operations

### Create Bucket
```
POST /v1/buckets
Content-Type: application/json

{"name": "my-bucket", "owner": "user1"}
```
Response: `201 Created`

### List Buckets
```
GET /v1/buckets
```
Response: `200 OK` with array of buckets

### Get Bucket
```
GET /v1/buckets/{name}
```
Response: `200 OK` with bucket details

### Delete Bucket
```
DELETE /v1/buckets/{name}
```
Response: `200 OK` (bucket must be empty)

## Object Operations

### Upload Object
```
PUT /v1/buckets/{bucket}/objects/{key}
Content-Type: application/octet-stream

<binary data>
```
Response:
```json
{
  "data": {
    "bucket": "my-bucket",
    "key": "photo.jpg",
    "size": 1048576,
    "checksum": "sha256hex...",
    "chunks": 1,
    "version": 1
  }
}
```

### Download Object
```
GET /v1/buckets/{bucket}/objects/{key}
```
Response: Binary data with headers:
- `Content-Type`: Original content type
- `X-Object-Checksum`: SHA-256 hex
- `X-Object-Version`: Version number

### Head Object
```
HEAD /v1/buckets/{bucket}/objects/{key}
```
Response: Headers only (Content-Length, Content-Type, X-Object-Version, X-Object-Checksum)

### List Objects
```
GET /v1/buckets/{bucket}/objects?prefix=photos/
```

### Delete Object
```
DELETE /v1/buckets/{bucket}/objects/{key}
```

## Signed URLs

### Generate Signed URL
```
POST /v1/buckets/{bucket}/objects/{key}/sign
Content-Type: application/json

{"method": "GET", "expiry_seconds": 3600}
```
Response:
```json
{
  "data": {
    "url": "http://localhost:8080/v1/buckets/my-bucket/objects/photo.jpg?signature=abc&expires=1234",
    "method": "GET",
    "expires_in": "3600s"
  }
}
```

### Use Signed URL
```
GET /v1/buckets/{bucket}/objects/{key}?signature={sig}&expires={unix_ts}
```
No Authorization header required.

## Admin Endpoints

### Audit Log
```
GET /admin/audit
Authorization: Bearer <admin-token>
```
Returns last 100 audit entries.

## Health & Metrics

### Health Check
```
GET /health
```
Available on all services (no auth required).

### JSON Metrics
```
GET /metrics
```

### Prometheus Metrics
```
GET /metrics/prometheus
```

## Internal Service APIs

### Metadata Service (:8081)

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/buckets` | GET, POST | List/create buckets |
| `/buckets/{name}` | GET, DELETE | Get/delete bucket |
| `/buckets/{bucket}/objects` | GET | List objects |
| `/buckets/{bucket}/objects/{key}` | GET, HEAD | Object metadata |
| `/buckets/{bucket}/objects/{key}/chunks` | GET | List an object's chunks |
| `/manifests` | PUT | Commit an object version and its chunks atomically |
| `/manifests?bucket=&key=` | GET, DELETE | Read or delete an object with its chunks |
| `/nodes` | GET, POST | List/register nodes |
| `/nodes/{id}` | GET, PUT | Get/update node |
| `/nodes/{id}/heartbeat` | POST | Node heartbeat |
| `/nodes/active` | GET | List active nodes |
| `/chunks` | GET | List all chunks |
| `/chunks/nodes` | PUT | Update which nodes hold a chunk |
| `/chunks/under-replicated` | GET | Find under-replicated chunks |

### Storage Node (:8082)

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/internal/chunks/{id}` | GET | Download chunk |
| `/internal/chunks/{id}` | PUT | Upload chunk |
| `/internal/chunks/{id}` | DELETE | Delete chunk |
| `/internal/chunks/{id}` | HEAD | Check chunk exists |
| `/internal/chunks/{id}/verify` | GET | Verify checksum |
| `/internal/chunks` | GET | List all chunks |
| `/internal/stats` | GET | Node stats |

### Worker (:8083)

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/jobs` | POST | Submit job |
| `/jobs` | GET | List jobs (filter by ?status=) |
| `/jobs/{id}` | GET | Get job details |
| `/stats` | GET | Queue statistics |

## Error Responses

All errors return:
```json
{"error": "description of what went wrong"}
```

HTTP status codes follow standard semantics (400, 401, 403, 404, 409, 429, 500, 502).
