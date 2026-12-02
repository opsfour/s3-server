# Configuration Reference

Portable runtime settings can be configured via environment variables. In
Laravel, they map to `config/s3-server.php`. In Symfony, they can be mirrored in
`config/packages/opsfour_s3_server.yaml` with `%env(...)%` processors; Symfony
service references such as Flysystem filesystems, event listeners, and custom
encryption services are configured in YAML rather than environment variables.

For environment-backed CLI option defaults in all standalone commands, a
documented default is used only when its environment variable is absent. An
explicit value of `0` is preserved exactly. Empty handling is option-specific:
an explicitly empty value is preserved when valid, such as for passwords or
prefixes, and otherwise rejected rather than replaced by a default.

## Network

| Variable | Default | Description |
|----------|---------|-------------|
| `S3_HOST` | `0.0.0.0` | Listen address |
| `S3_PORT` | `9000` | Listen port |
| `S3_REGION` | `us-east-1` | AWS region identifier (returned in location responses) |
| `S3_MAX_CONNECTIONS` | `10000` | Maximum concurrent connections |
| `S3_BODY_SIZE_LIMIT` | `5368709120` | Max request body size in bytes (default 5 GiB) |
| `S3_POST_SPOOL_BUDGET` | unset | Deprecated compatibility alias for `S3_STORAGE_TEMP_BUDGET`; alone it supplies the canonical value, while explicitly setting both requires equality and never creates a separate pool |
| `S3_BASE_DOMAIN` | - | Base domain for virtual-hosted-style requests (e.g., `s3.example.com`) |
| `S3_STRICT_BUCKET_NAMING` | `true` | Reject AWS-reserved bucket name prefixes and suffixes |

Browser POST and checksum spools consume the canonical node-local storage
temporary contract documented below. They do not have an independent budget.

## TLS

| Variable | Default | Description |
|----------|---------|-------------|
| `S3_TLS_CERT` | - | Path to TLS certificate file (PEM) |
| `S3_TLS_KEY` | - | Path to TLS private key file (PEM) |
| `S3_TRUSTED_PROXY_CIDRS` | empty | Comma-separated exact CIDRs of directly connected trusted proxy peers; enables validated `X-Forwarded-Proto`/`X-Forwarded-For` for policy, rate limits and logs. |

When both are set, the server listens on HTTPS. Use HTTPS for presigned URLs in
production, either directly or through a TLS-terminating trusted proxy.
If TLS terminates at a reverse proxy, configure only its direct peer addresses
in `S3_TRUSTED_PROXY_CIDRS` and block direct access to the API process. Missing or
ambiguous `X-Forwarded-Proto` is insecure even when the backend connection uses
TLS. S3 and admin requests from a trusted peer require a valid
`X-Forwarded-For`; liveness and readiness probes ignore missing or invalid
chains. The default empty
list ignores forwarded headers.

## Storage

`filesystem` is the storage driver for the current production target. The
explicit `aws-s3` driver may start only with PostgreSQL after its provider
profile and complete writer inventory pass; it remains pre-production until
the bounded qualification run is accepted. `flysystem`, remote or
shared storage, and `memory` belong to experimental or test-only profiles until the exact deployment is qualified. See the canonical
[storage support matrix](storage-backends.md).

| Variable | Default | Description |
|----------|---------|-------------|
| `S3_STORAGE_DRIVER` | `filesystem` | Storage backend: `filesystem`, `aws-s3`, `flysystem`, or `memory`. `aws-s3` is fence-complete with PostgreSQL but is not production-qualified until its release run succeeds. |
| `S3_ALLOW_UNFENCED_STORAGE_FOR_TESTS` | `false` | **Unsafe test-only override:** permits API startup with Flysystem or unverified custom storage tiers. Never enable in production; a remote late write may recreate an abandoned path after cleanup. Laravel uses `allow_unfenced_storage_for_tests`; Symfony uses `server.allow_unfenced_storage_for_tests`. |
| `S3_STORAGE_TEMP_DIR` | `sys_get_temp_dir()/opsfour-s3-server-temp` | Canonical node-local coordinator root shared by request spools and all storage staging |
| `S3_STORAGE_TEMP_BUDGET` | `10737418240` (10 GiB) | One aggregate logical limit for request, local filesystem, AWS foreground, and direct/worker Flysystem staging among processes sharing `S3_STORAGE_TEMP_DIR`; writes that exceed availability receive 503 SlowDown |
| `S3_STORAGE_TEMP_RESERVE` | `1073741824` (1 GiB) | Minimum physical free space retained on every involved staging filesystem; effective availability is the smaller of logical availability and physical free space above this reserve |
| `S3_FLYSYSTEM_WORKERS` | `0` | Workers per Flysystem pool; remote mode creates separate read and write pools, each with this limit (up to twice this many processes). A positive value is required when evaluating non-blocking remote I/O. It does not qualify that profile for production. |
| `S3_FLYSYSTEM_FIRST_BYTE_TIMEOUT_SECONDS` | `20` | Maximum time for a worker-backed GET to acquire a read worker and produce its first byte; expiry returns 503 SlowDown. At most one extra GET waits per read worker; excess requests receive immediate 503. A third-party adapter blocked in synchronous I/O may retain its worker until that call ends. |
| `S3_FLYSYSTEM_FACTORY_SERVICE` | none | Laravel service ID of a serializable `FlysystemFilesystemFactory` |
| `S3_BACKING_BUCKET` | - | Backing S3 bucket; required by standalone Flysystem mode |
| `S3_BACKING_REGION` | - | Backing S3 region; required by standalone Flysystem mode |
| `S3_BACKING_ACCESS_KEY` | - | Dedicated backing S3 access key; required by standalone Flysystem mode |
| `S3_BACKING_SECRET_KEY` | - | Dedicated backing S3 secret key; required by standalone Flysystem mode |
| `S3_BACKING_ENDPOINT` | AWS default | Optional HTTPS S3-compatible endpoint for Linode, MinIO, R2, and similar providers; malformed endpoints and plaintext HTTP fail startup |
| `S3_BACKING_ALLOW_INSECURE_HTTP_FOR_TESTS` | `false` | **Unsafe test-only override:** permits an HTTP `S3_BACKING_ENDPOINT` for isolated synthetic/local tests. Never enable for production or a non-loopback endpoint. |
| `S3_BACKING_PATH_STYLE` | `false` | Use path-style requests against the backing S3 endpoint |
| `S3_BACKING_PREFIX` | - | Optional key prefix inside the backing bucket |
| `S3_BACKING_CONNECT_TIMEOUT_SECONDS` | `5` | Connection timeout for the built-in backing S3 Flysystem factory |
| `S3_BACKING_READ_TIMEOUT_SECONDS` | `15` | Per-source-read idle timeout for worker-backed S3 GETs; the worker resets it after each chunk. A timeout before API headers returns 503; after headers it truncates the response and releases the read worker. |
| `S3_BACKING_REQUEST_TIMEOUT_SECONDS` | `0` | Optional total backing S3 request timeout; `0` leaves long transfers uncapped. If set, it must be at least the connect timeout. |
| `S3_AWS_BUCKET` | - | Plain AWS General Purpose Bucket name required by `aws-s3`; ARNs, access-point/MRAP aliases, and directory buckets are rejected. |
| `S3_AWS_REGION` | - | Exact known commercial AWS region required by `aws-s3`; GovCloud, China, ISO, and unknown partitions are rejected. |
| `S3_AWS_EXPECTED_OWNER_ID` | - | Required 12-digit expected AWS account ID. It is sent as `ExpectedBucketOwner` on every admission probe and is never included in diagnostics. |
| `S3_AWS_DATA_PREFIX` | - | Required canonical data prefix for the explicit provider profile. |
| `S3_AWS_RESERVED_PREFIX` | - | Required canonical attempt/seal prefix; it must not overlap the data prefix or another tier namespace. |
| `S3_AWS_CONNECT_TIMEOUT_SECONDS` | `5` | Per-request AWS admission connection timeout, constrained to 1–30 seconds. |
| `S3_AWS_READ_TIMEOUT_SECONDS` | `15` | Per-request AWS admission read timeout, constrained to 1–120 seconds and no longer than the request timeout. |
| `S3_AWS_REQUEST_TIMEOUT_SECONDS` | `20` | Timeout applied independently to each admission request (HeadBucket and GetBucketVersioning), not to the whole admission sequence; constrained to 1–120 seconds and no shorter than connect/read timeouts. |
| `S3_AWS_READ_WORKERS` | `2` | Dedicated process workers for qualified AWS committed-object and multipart-part payload reads; constrained to 1–64. |
| `S3_AWS_READ_WAITERS` | `2` | Maximum queued qualified AWS payload reads per process; excess admission returns `SlowDown`. |
| `S3_AWS_READ_ADMISSION_TIMEOUT_SECONDS` | `5` | Maximum wait for a dedicated AWS payload-read slot before `SlowDown`; constrained to 1–300 seconds. |
| `S3_AWS_READ_FIRST_BYTE_TIMEOUT_SECONDS` | `20` | Maximum time to reconstruct the worker client, verify provider evidence, and prime the first chunk before response headers; constrained to 1–300 seconds. |
| `S3_STORAGE_PATH` | - | Root directory for object data (required for `filesystem`) |
| `S3_REQUEST_BODY_SPOOL_WORKERS` | `8` | Process workers for checksum validation, request-body replay, and host-wide temporary-budget accounting |
| `S3_LOCAL_WRITE_WORKER_TIMEOUT_SECONDS` | `300` | Maximum seconds to await a dispatched local PutObject or multipart-part filesystem worker; a timeout returns an uncertain write while the durable intent remains available for recovery |
| `S3_ENFORCE_MIN_PART_SIZE` | `true` | Require every non-final multipart part to be at least 5 MiB |

See [Storage Backends](storage-backends.md) for driver-specific configuration.
The coordinator stores locked process and reservation records under
`.opsfour-s3-storage-budget`. Live processes must use identical directory,
budget, and reserve values. Known worst-case sizes are reserved before source
ingestion; unknown streams reserve each bounded chunk before writing. Recovery
deletes only proven abandoned regular files with matching device, inode, and
owner identity. Unknown, replaced, symlinked, or otherwise unaccounted entries
are never followed or deleted and close mutation readiness until an operator
resolves them. The fixed budget is host-local admission capacity, not a
cluster-wide temporary-storage quota; durable PostgreSQL quotas remain the
cross-node authority.

The `aws-s3` profile always uses virtual-hosted HTTPS resolution and the AWS SDK
default credential provider chain. It has no configuration fields for inline
credentials, custom endpoints, path-style addressing, or retry overrides. AWS
environment/shared-config endpoint URLs and endpoint-mode toggles cannot change
this qualified endpoint contract.
Physical storage tiers are configured as arrays in Laravel config or Symfony
YAML, because each tier needs a named backend and optional service references.

## Metadata

| Variable | Default | Description |
|----------|---------|-------------|
| `S3_METADATA_DRIVER` | `sqlite` | Metadata backend: `sqlite`, `postgres`, or `mysql` |
| `S3_METADATA_DSN` | - | Connection string for postgres/mysql |
| `S3_METADATA_PATH` | `{storagePath}/.opsfour/metadata.sqlite` | Explicit standalone SQLite database path; an existing legacy `{storagePath}/metadata.sqlite` file remains the automatic default, while the presence of both files requires an explicit choice. When configured, an explicitly empty value is rejected rather than replaced with a storage-derived path. |
| `S3_METADATA_CACHE_TTL` | `5.0` | Finite, non-negative CORS metadata cache TTL in seconds (0 to disable); ownership, policies, Public Access Block, encryption, and versioning are always read from the shared store |
| `S3_CLUSTER_ID` | - | Enables cluster mode and names the shared admission contract. Requires PostgreSQL, qualified storage, `S3_CLUSTER_NODE_ID`, and `S3_CLUSTER_DATABASE_ID`. |
| `S3_CLUSTER_NODE_ID` | - | Stable operator-assigned node identity. It is diagnostic only and is excluded from shared equivalence. |
| `S3_CLUSTER_DATABASE_ID` | - | Exact 32-character identity printed by `metadata:migrate`; pins the process to the intended PostgreSQL metadata database and is never inferred from its DSN. |
| `S3_CLUSTER_ROLES` | - | Required in cluster mode. Comma-separated non-empty subset of `api,lifecycle,webhook,transition,restore,garbage,reconcile`; duplicates, blanks, and unknown values fail startup. |
| `S3_CLUSTER_REQUIRED_ROLES` | all roles | Shared comma-separated coverage policy. Every process must use the same canonical policy even though its assigned roles may differ. |

See [Metadata Backends](metadata-backends.md) for driver-specific configuration.

Cluster mode creates one random process incarnation and admits a canonical,
secret-free fingerprint covering protocol, stable database identity/schema,
qualified storage and fence, a canonical name-sorted tier map, encryption, the database credential
store and credential-cache TTL, normalized OIDC public-key/issuer/audience,
owner mapping and clock skew, compatibility settings, the explicit-role protocol,
and the canonical required-role policy. Assigned process roles are membership data,
not equality-fingerprint data. Cluster/node/incarnation IDs, connection strings,
credentials, host/port, timeouts, worker counts, and customer identifiers do
not enter the shared category digests. Cluster health exposes only the
configured cluster/node identity, random process incarnation, protocol, assigned
roles, live/missing required-role coverage, admission state, and at most one bounded mismatch category. A persisted
category mismatch keeps `/.live` at 200, makes `/.health` unready, rejects S3
work before body ingestion, blocks credential/quota admin APIs, and pauses background
claims until a complete authoritative comparison matches again. Database
unavailability is reported as `admission=unavailable`, not as a persisted
mismatch. Each cluster process also holds one dedicated PostgreSQL admission
connection in addition to its normal metadata pool; size the database connection
limit for that extra slot per process.

### DSN Formats

```bash
# PostgreSQL
S3_METADATA_DSN="host=localhost port=5432 dbname=s3server user=s3 password=secret"

# MySQL
S3_METADATA_DSN="host=localhost;port=3306;dbname=s3server;user=s3;password=secret"
```

## Credentials

| Variable | Default | Description |
|----------|---------|-------------|
| `S3_CREDENTIALS_DRIVER` | `memory` | Configured provider: `memory`, `database`, or `file`; `chain` is available only through the programmatic factory API |
| `S3_ACCESS_KEY` | - | Access key ID (memory driver) |
| `S3_SECRET_KEY` | - | Secret access key (memory driver) |
| `S3_OWNER_ID` | - | Owner/tenant ID (memory driver) |
| `S3_DISPLAY_NAME` | - | Display name (memory driver) |
| `S3_CREDENTIALS_DSN` | - | PDO DSN (database driver), for example `pgsql:host=db;port=5432;dbname=s3server`; an explicitly empty configured value is rejected rather than replaced with a default. |
| `S3_CREDENTIALS_USERNAME` | - | Database username (database driver) |
| `S3_CREDENTIALS_PASSWORD` | - | Database password (database driver) |
| `S3_CREDENTIALS_CACHE_TTL` | `1.0` | Positive lookup cache in seconds; `0` observes revocations on the next request |
| `S3_CREDENTIALS_WORKERS` | `4` | Worker processes that isolate PDO credential operations from the HTTP event loop; `0` opts into synchronous PDO |
| `S3_CREDENTIALS_OPERATION_TIMEOUT_SECONDS` | `15` | Maximum runtime of one credential database operation in a serving process |
| `S3_CREDENTIALS_PATH` | - | JSON file path (file driver); an explicitly empty configured value is rejected rather than replaced with a fallback path. |

When a database credential provider is configured, `/.health` performs a
read-only availability probe against that same provider. Credential database
outages therefore remove the server from readiness while `/.live` remains
available for process supervision. Serving integrations use the bounded worker
pool and operation timeout above; credential management commands continue to
run synchronously.

See [Authentication](authentication.md) for multi-user setup.

## Admin APIs and External IAM

| Variable | Default | Description |
|----------|---------|-------------|
| `S3_ADMIN_API_TOKEN` | - | Bearer token for protected quota runtime APIs under `/.admin/quotas`; full PUT payloads and paginated listing are documented in [Authentication](authentication.md) |
| `S3_METRICS_BEARER_TOKEN` | - | Optional bearer token required by `/.metrics`; an explicitly empty value fails startup. Strongly recommended unless network policy already isolates the endpoint |
| `S3_EXTERNAL_IAM_ENABLED` | `false` | Enable external OIDC/JWT credential issuing API; explicit values must be boolean `true`/`false` |
| `S3_EXTERNAL_IAM_ADMIN_TOKEN` | - | Bearer token for external credential issuing API; also used as quota admin fallback when `S3_ADMIN_API_TOKEN` is unset |
| `S3_EXTERNAL_IAM_ISSUER` | required when enabled | Expected JWT issuer |
| `S3_EXTERNAL_IAM_AUDIENCE` | required when enabled | Expected JWT audience |
| `S3_EXTERNAL_IAM_JWKS_PATH` | - | Local JWKS file used to verify RS256 JWTs; mutually exclusive with the other single-issuer key sources |
| `S3_EXTERNAL_IAM_PUBLIC_KEY_PATH` | - | PEM public key file used to verify RS256 JWTs; RSA must be at least 2,048 bits |
| `S3_EXTERNAL_IAM_PUBLIC_KEY` | - | Inline PEM public key used to verify RS256 JWTs; RSA must be at least 2,048 bits |
| `S3_EXTERNAL_IAM_OWNER_CLAIM` | `sub` | JWT claim mapped to S3 owner ID |
| `S3_EXTERNAL_IAM_DISPLAY_NAME_CLAIM` | `preferred_username` | JWT claim mapped to credential display name |
| `S3_EXTERNAL_IAM_GROUPS_CLAIM` | `groups` | JWT groups claim |
| `S3_EXTERNAL_IAM_POLICY_NAMES_CLAIM` | - | JWT claim listing policy names to attach |
| `S3_EXTERNAL_IAM_ALLOWED_PREFIXES_CLAIM` | - | JWT claim listing allowed object prefixes |
| `S3_EXTERNAL_IAM_OWNER_PREFIX` | - | Prefix prepended to mapped owner IDs |
| `S3_EXTERNAL_IAM_CLOCK_SKEW_SECONDS` | `60` | Allowed JWT clock skew; integer from `0` through `3600` |

External issuance requires a credential provider with atomic create, revoke,
and bounded expired-credential pruning support. Built-in memory, file, and
database providers support this contract; the file provider remains limited to
the documented single-process profile.

Local `S3_EXTERNAL_IAM_JWKS_PATH` and `S3_EXTERNAL_IAM_PUBLIC_KEY_PATH` files
must pass the ownership, write-permission, trusted-ancestor, regular-file,
1 MiB size, and stable-read checks described in
[External IAM / OIDC Credential Issuer](authentication.md#external-iam--oidc-credential-issuer).

See [Authentication](authentication.md) for credential provider setup, runtime
quota admin APIs, and external IAM/OIDC examples.

## Quotas

Quota values are hard limits enforced before metadata commits. Set a value to
`0` to disable that limit.

| Variable | Default | Description |
|----------|---------|-------------|
| `S3_QUOTA_MAX_BUCKETS_PER_OWNER` | `0` | Maximum buckets per owner/account |
| `S3_QUOTA_MAX_OBJECTS_PER_BUCKET` | `0` | Maximum stored objects and retained versions per bucket; delete markers excluded |
| `S3_QUOTA_MAX_BYTES_PER_BUCKET` | `0` | Maximum stored object and retained-version bytes per bucket |
| `S3_QUOTA_MAX_BYTES_PER_OWNER` | `0` | Maximum stored object bytes owned by one account across all buckets |
| `S3_QUOTA_MAX_MULTIPART_UPLOADS_PER_BUCKET` | `0` | Maximum active multipart uploads per bucket |
| `S3_QUOTA_MAX_MULTIPART_UPLOADS_PER_OWNER` | `0` | Maximum active multipart uploads across all buckets for one owner/account |
| `S3_QUOTA_MAX_MULTIPART_BYTES_PER_BUCKET` | `0` | Maximum staged multipart bytes per bucket |
| `S3_QUOTA_MAX_MULTIPART_BYTES_PER_OWNER` | `0` | Maximum staged multipart bytes across all buckets for one owner/account |

Per-account overrides are stored in metadata and can be managed through the
admin API, Laravel Artisan command, or Symfony console command. Normal bucket
and owner byte limits also include staged multipart data, preventing incomplete
uploads from bypassing storage quotas. Bucket limits use the bucket owner's
configuration and count objects and uploads from every account in that bucket.
Owner limits use the object's or multipart upload's owner, including writes into
another account's bucket. Stored byte totals include retained object versions.
Delete markers are excluded. Removing an object or historical version releases
usage from that version's persisted owner, not from the bucket owner or delete
actor; delete commits lock that accounting principal before mutation.

## Encryption

| Variable | Default | Description |
|----------|---------|-------------|
| `S3_ENCRYPTION_MASTER_KEY` | - | Single SSE-S3 master key (base64, 32 bytes decoded); not required for SSE-C; an explicitly empty value fails startup |
| `S3_ENCRYPTION_MASTER_KEYS` | - | Multi-key SSE-S3 JSON for rotation (see below); not required for SSE-C; when present, even if empty or `0`, it is validated and never falls back to the single key |
| `S3_MASTER_KEY_PROVIDER` | `config` | Key provider: `config`, `redis`, or `vault` |
| `S3_MAX_ENCRYPTED_OBJECT_SIZE` | `268435456` | Max direct SSE-S3/SSE-C PutObject/CopyObject size (256 MiB); budget at least 1.5 GiB PHP `memory_limit` per API process at the default cap, or lower this limit. Runtime memory headroom can reject smaller objects on constrained workers. Multipart staging has separate limits. |

### Key Rotation Format

```bash
# Multi-key: first key is active, others decrypt historical data
S3_ENCRYPTION_MASTER_KEYS='{"key-2025":"base64encodedKey...","key-2024":"base64encodedOldKey..."}'
```

See [Encryption](encryption.md) for key rotation procedures.

`aws:kms` request headers and bucket defaults fail closed with
`NotImplemented`. A real KMS adapter is not bundled. Redis and Vault are master
key sources for the built-in SSE-S3 envelope encryption and are not AWS KMS API
emulators.

### Redis Key Provider

| Variable | Default | Description |
|----------|---------|-------------|
| `S3_REDIS_MASTER_KEY_DSN` | - | Redis connection string; an explicitly empty value fails startup |
| `S3_REDIS_MASTER_KEY_NAME` | `s3:master-key` | Redis key for legacy single-key; the default applies only when absent, an empty name fails, and `0` is used literally |

For multi-key mode, store the key map in the `s3:master-keys` hash and the
required active key ID in `s3:active-key-id`.

### Vault Key Provider

| Variable | Default | Description |
|----------|---------|-------------|
| `S3_VAULT_ADDR` | - | Vault server URL (must be HTTPS); an explicitly empty value fails startup |
| `S3_VAULT_TOKEN` | - | Vault authentication token; an explicitly empty value fails startup |
| `S3_VAULT_PATH` | `secret/data/s3-server/master-key` | KV v2 secret path; the default applies only when absent, an empty path fails, and `0` is used literally |
| `S3_VAULT_KEY_FIELD` | `key` | Field name in secret data; the default applies only when absent, an empty field fails, and `0` is used literally |

For multi-key mode, the KV v2 data must contain `keys` and an `activeKeyId`
which names one entry. Vault responses are bounded to 1 MiB.

## Rate Limiting

| Variable | Default | Description |
|----------|---------|-------------|
| `S3_RATE_LIMIT` | `1000` | Max requests per second per IP (0 = unlimited) |

Rate limit state is persisted in the metadata database and survives server
restarts. PostgreSQL and MySQL can share rate-limit state when evaluating an
experimental multi-process or multi-host profile; that capability alone does
not qualify the topology. An enabled limit fails closed with S3 `SlowDown`
(503) when its database check fails; `/.health` reports degraded after its next
rate-limit probe (within 30 seconds), while `/.live` remains available. With
`S3_RATE_LIMIT=0`, no rate-limit database check runs.
An embedded `S3Server` with no metadata store refuses to start while the limit
is positive; set `perClientRateLimit` to `0` only for an intentionally
unlimited metadata-free embedding.

Management requests under `/.admin/*` fail closed when their rate-limit check
fails. `/.metrics` bypasses client rate limiting, like `/.live` and `/.health`,
so rate-limit database failures do not hide metrics. Downstream handler,
backend, and rate-limit errors retain the management JSON or plain-text format,
include `Cache-Control: no-store`, and do not expose backend details. The shared HTTP
framing and header-contract check runs before management routing and still
returns S3 XML for malformed transport requests. Reserved management paths
return 404 for unknown subpaths or disabled admin APIs and 405 with `Allow`
for unsupported methods; they never fall through to S3 bucket or object
routing.

## Notifications

| Variable | Default | Description |
|----------|---------|-------------|
| `S3_NOTIFICATION_REQUIRE_HTTPS` | `true` | Reject plaintext HTTP webhook configurations and redirects; the worker also blocks legacy stored HTTP destinations |
| `S3_NOTIFICATION_WORKER` | `true` | Standalone-only compatibility switch for queued webhook processing. Cluster mode uses the explicit `webhook` role. |

The standalone command reads this environment variable directly. Laravel
reads it through the published `s3-server.php` config. For Symfony, set
`opsfour_s3_server.notifications.worker_enabled` in the bundle configuration.

Keep HTTPS enforcement enabled in production. Setting it to `false` only
relaxes the transport requirement; private, reserved, loopback, and link-local
destinations remain blocked by the notification SSRF policy.

## Timeouts

| Variable | Default | Description |
|----------|---------|-------------|
| `S3_CONNECTION_IDLE_TIMEOUT` | `60` | HTTP/2 idle connection timeout (seconds) |
| `S3_READ_TIMEOUT` | `300` | Request stream inactivity timeout (seconds) |
| `S3_WRITE_TIMEOUT` | `300` | Response stream inactivity timeout (seconds) |
| `S3_SHUTDOWN_DRAIN_TIMEOUT` | `30` | Maximum seconds for each bounded HTTP, background, or in-process listener drain before shutdown fails safely with its dependencies still owned |
| `S3_SHUTDOWN_READINESS_DELAY` | `5` | Seconds (0-300) to publish readiness 503 and reject new work while liveness and authenticated metrics remain reachable before listeners close |

Amp's HTTP/1 driver currently uses one inactivity timeout for keep-alive,
request reads, and response writes. The package sets that value to the larger
of `S3_READ_TIMEOUT` and `S3_WRITE_TIMEOUT`, so the HTTP/1 keep-alive timeout is
300 seconds with these defaults. `S3_CONNECTION_IDLE_TIMEOUT` applies to
HTTP/2 connections. Set both stream timeouts to the desired HTTP/1 inactivity
limit if a shorter keep-alive period is required; this also limits pauses
during active transfers.

## Lifecycle Processing

The lifecycle runner is wired into the runtime for standalone, Laravel, and
Symfony entry points. Work is bounded per sweep so large buckets are cleaned or
transitioned incrementally.

| Variable | Default | Description |
|----------|---------|-------------|
| `S3_LIFECYCLE_INTERVAL_SECONDS` | `60` | Seconds between lifecycle sweeps |
| `S3_LIFECYCLE_BATCH_SIZE` | `1000` | Maximum rows fetched per lifecycle query |
| `S3_LIFECYCLE_MAX_ACTIONS_PER_RUN` | `1000` | Maximum destructive or mutating actions per sweep; also bounds candidates examined per sweep independently |
| `S3_LIFECYCLE_LOCK_TTL_SECONDS` | `300` | Metadata-backed lifecycle claim TTL; coordinated multi-process runners are a later profile |
| `S3_MULTIPART_MAX_AGE_SECONDS` | `604800` | Global maximum age for incomplete multipart uploads; exact seconds, `0` disables global cleanup |

Lifecycle rules can expire objects, clean noncurrent versions, abort incomplete
multipart uploads, and move data between configured physical storage tiers. See
[Lifecycle Rules](lifecycle.md) and [Storage Backends](storage-backends.md).
Each transition `StorageClass` must match a configured physical tier when the
rule is saved; otherwise the S3 API rejects the replacement.

## S3 Select

| Variable | Default | Description |
|----------|---------|-------------|
| `S3_MAX_SELECT_OBJECT_SIZE` | `67108864` | Configured object cap for buffered S3 Select (64 MiB default and hard maximum). Smaller inputs may still be rejected when PHP lacks headroom or rows expand substantially; values above 64 MiB do not raise the hard limit. See [S3 Select](s3-select.md). |

## Website Hosting

| Variable | Default | Description |
|----------|---------|-------------|
| `S3_WEBSITE_HOST_PATTERN` | - | Host pattern for website-enabled buckets (e.g., `{bucket}.s3-website.example.com`) |

Website configuration activates routing for the dedicated website host, but it
does not make a private object public. Anonymous website `GET` and `HEAD`
requests require either an `AllUsers` object ACL with `READ` or a matching
bucket-policy `Allow` for `s3:GetObject`. Explicit policy denies and
`IgnorePublicAcls`/`RestrictPublicBuckets` are enforced. This matches the
permission model used by Amazon S3 and Linode website hosting.

## Parallelism

| Variable | Default | Description |
|----------|---------|-------------|
| `S3_SQLITE_WORKERS` | `4` | Number of Amp parallel workers for file-backed SQLite (`0` = blocking mode) |
| `S3_ENCRYPTION_WORKERS` | `0` | Number of Amp parallel workers for encryption (0 = inline) |
| `S3_SELECT_WORKERS` | `1` | Number of Amp parallel workers for S3 Select. One worker isolates buffered query processing from the API process; `0` opts into inline processing. Buffered Select admission currently permits one request per API process, so values above 1 provide spare workers rather than parallel Select throughput. |
| `S3_ENCRYPTION_THRESHOLD` | `65536` | Object size threshold for offloading encryption to workers (bytes) |

File-backed SQLite is wrapped in a `ParallelSqliteMetadataStore` by default,
preventing its lock waits from blocking the event loop. Set
`S3_SQLITE_WORKERS=0` for the explicit blocking mode. The `:memory:` path stays
synchronous because its database cannot be shared between worker processes.

## Example .env

```bash
# Network
S3_HOST=0.0.0.0
S3_PORT=9000
S3_REGION=us-east-1

# Storage
S3_STORAGE_DRIVER=filesystem
S3_STORAGE_PATH=/var/data/s3

# Metadata (production)
S3_METADATA_DRIVER=postgres
S3_METADATA_DSN="host=db.internal port=5432 dbname=s3server user=s3 password=secret"

# Credentials
S3_CREDENTIALS_DRIVER=database
S3_CREDENTIALS_DSN="pgsql:host=db.internal;port=5432;dbname=s3server"
S3_CREDENTIALS_USERNAME=s3
S3_CREDENTIALS_PASSWORD=secret
S3_CREDENTIALS_CACHE_TTL=1
S3_CREDENTIALS_WORKERS=4
S3_CREDENTIALS_OPERATION_TIMEOUT_SECONDS=15

# Admin APIs
S3_ADMIN_API_TOKEN=change-me
S3_METRICS_BEARER_TOKEN=change-metrics-token

# Quotas
S3_QUOTA_MAX_BUCKETS_PER_OWNER=0
S3_QUOTA_MAX_OBJECTS_PER_BUCKET=0
S3_QUOTA_MAX_BYTES_PER_BUCKET=0
S3_QUOTA_MAX_MULTIPART_UPLOADS_PER_BUCKET=0
S3_QUOTA_MAX_MULTIPART_BYTES_PER_BUCKET=0
S3_QUOTA_MAX_BYTES_PER_OWNER=0

# Lifecycle
S3_LIFECYCLE_INTERVAL_SECONDS=60
S3_LIFECYCLE_BATCH_SIZE=1000
S3_LIFECYCLE_MAX_ACTIONS_PER_RUN=1000
S3_LIFECYCLE_LOCK_TTL_SECONDS=300

# Encryption
S3_ENCRYPTION_MASTER_KEYS='{"key-2025":"BASE64_ENCODED_32_BYTE_KEY"}'

# Rate limiting
S3_RATE_LIMIT=1000

# TLS
S3_TLS_CERT=/etc/ssl/certs/s3.pem
S3_TLS_KEY=/etc/ssl/private/s3.key
S3_TRUSTED_PROXY_CIDRS=10.0.1.10/32

# Timeouts
S3_SHUTDOWN_DRAIN_TIMEOUT=30
S3_SHUTDOWN_READINESS_DELAY=5
```
