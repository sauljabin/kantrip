# Kantrip Usage

Kantrip saves Kafka connection profiles and runs clients with them:

```bash
kantrip add local
kantrip doctor
kantrip list
kantrip describe local
kantrip ping local
kantrip exec local -- kcat -L
```

See [Compatibility](COMPATIBILITY.md) for supported clients, authentication
methods, and file formats.

## Contents

- [Short command names](#short-command-names)
- [Local diagnostics](#local-diagnostics)
- [Kafka and registry connectivity](#kafka-and-registry-connectivity)
- [First profile](#first-profile)
- [Profile workflow](#profile-workflow)
- [Session supervision and recovery](#session-supervision-and-recovery)
- [Displaying the active profile in your prompt](#displaying-the-active-profile-in-your-prompt)
  - [Choose a display style](#choose-a-display-style)
  - [Starship](#starship)
  - [Zsh](#zsh)
  - [Powerlevel10k](#powerlevel10k)
  - [Bash](#bash)
  - [Fish](#fish)
  - [Verify the prompt](#verify-the-prompt)
- [Supported command-line tools](#supported-command-line-tools)
  - [kcat](#kcat)
  - [Apache Kafka and Confluent Kafka commands](#apache-kafka-and-confluent-kafka-commands)
  - [Additional Confluent Schema Registry console clients](#additional-confluent-schema-registry-console-clients)
  - [Kaskade](#kaskade)
  - [kaf](#kaf)
  - [kcl](#kcl)
  - [kafui](#kafui)
- [Profile storage](#profile-storage)
- [Credential vault](#credential-vault)
  - [macOS vault](#macos-vault)
  - [Linux vault](#linux-vault)
- [Application environment from `kantrip exec`](#application-environment-from-kantrip-exec)
  - [Environment precedence](#environment-precedence)
  - [Kafka variables](#kafka-variables)
  - [Registry variables](#registry-variables)
  - [Kantrip session metadata](#kantrip-session-metadata)
- [Output and color](#output-and-color)
- [Agent skill and cheatsheet](#agent-skill-and-cheatsheet)

## Short command names

Kantrip doesn't install shortcuts, but if you want a shorter command, the
suggested one is `kan`. Make it a symlink in a directory on your `PATH`, such as
`~/.local/bin`:

```bash
ln -s "$(command -v kantrip)" ~/.local/bin/kan
```

A symlink works everywhere a command does: in every shell, in session shells,
and in scripts. The rest of this guide uses `kantrip`.

Clients take short names the same way. Kantrip follows the link and configures
the client it points to, both in `kantrip exec PROFILE -- kas admin` and in
session shells:

```bash
ln -s "$(command -v kaskade)" ~/.local/bin/kas
```

Use symlinks rather than aliases or wrapper scripts. Kantrip can't tell which
client an alias to a full path or a wrapper script runs, so that client runs
without the profile's connection.

## Local diagnostics

Run `kantrip doctor` to inspect the installation without opening a Kafka
connection:

```bash
kantrip doctor
```

Doctor groups its checks under System, Profiles, Credentials, Session, and
Clients, names any missing commands, and ends with a summary. It checks the
profile database, the credential vault, Registry settings, pending credential
cleanup, sessions, leftover session files, and installed clients, including
any that are older than Kantrip supports.

It reads every secret each profile references, for Kafka and the Registry,
OAuth client secrets included, and reports each one as stored, missing, or
unavailable under its field name, such as `registry.auth.token`. It never prints
the values. It also checks that certificates and keys are valid and when the
certificates expire. Before reading anything, doctor says where the [credential vault](#credential-vault) is and
whether it's locked. On macOS it also shows the vault's lock setting while it's
unlocked. Add `-v`/`--verbose` for paths, the backend, and every individual
check.

Doctor always lists the sessions on this machine, one line each with the
profile, revision, and age; `-v` adds the session ID, supervisor PID, and path.
The Session section also says whether the current shell is inside a Kantrip
session. Stale sessions come with a `--repair` hint. An entry Kantrip can't
verify as its own is reported by path, and you have to inspect and remove it
yourself, because `--repair` never deletes it.

To check a single profile and its sessions, name it. The title shows the
profile, and the database line still counts every profile:

```bash
kantrip doctor production
kantrip doctor production -v
```

A missing optional client, or no profile database yet on a first run, gives a
warning. An invalid database, unsupported Registry settings, or inconsistent
session state make doctor exit with status 1. Doctor never contacts Kafka or a
Registry.

Commands that use profiles apply database migrations automatically. A plain
`doctor` run only reports pending work and never creates or changes anything.
`kantrip doctor --repair` does the maintenance: it migrates the profile
database, finishes pending credential cleanup, removes a deleted macOS vault
from Keychain Access, removes stale sessions it has validated, and then runs the
checks again. There's no separate migration or cleanup command. Each migration
backup is named with its UTC creation time and a unique suffix, so a later
migration never overwrites an earlier backup. Unreleased databases without a
migration history aren't supported and have to be recreated.

A profile database created by a pre-release (alpha or beta) version is rejected
with "created by a pre-release version of Kantrip". Kantrip does not modify it.
To start over, move it aside and add your profiles again:

```bash
mv ~/.local/share/kantrip/profiles.db ~/.local/share/kantrip/profiles.db.pre-release
```

Use the path reported by `kantrip doctor --verbose` if you set
`KANTRIP_DATABASE` or `XDG_DATA_HOME`. The old credentials stay in the OS
credential store under the service name `kantrip`. Delete them once the new
profiles work, as [Credential vault](#credential-vault) describes for each
platform.

## Kafka and registry connectivity

Check Kafka and, when configured, registry connectivity:

```bash
kantrip ping local
```

`ping` watches librdkafka's connection-state callbacks until one of the
configured or discovered brokers reaches `UP`, after whatever TLS and SASL
exchange the profile needs. It doesn't request topics, groups, schemas, or a
cluster description. With plaintext, that shows the broker is reachable; with
TLS alone, that the server's identity checks out; with SASL or mTLS, that the
authentication exchange succeeded. None of them shows what the client is
allowed to do with topics, groups, or the cluster.

The Registry check sends one bounded read query: `/subjects?limit=1` to a
Confluent-compatible Registry, including Apicurio's ccompat API (the URL is
used as is), or `/search/versions?limit=1` to native Apicurio v3. Confluent's
authorization treats subject listing as `GLOBAL_READ`, not `SCHEMA_READ`;
standard Apicurio RBAC allows version search for `sr-readonly`, `sr-developer`,
and `sr-admin`. A proxy in front of the Registry must allow that endpoint,
because there's no fallback to another one. A valid empty list is a success, so
a passing check says nothing about access to a particular schema or permission
to write.

For an authenticated profile, `ping` sends the same query again without
credentials and expects HTTP 401/403, or for mTLS a TLS handshake rejected for
lack of a client certificate. If the anonymous query succeeds too, the Registry
is reachable but your credentials weren't tested: `ping` reports it as ok with
the proof "endpoint also allows anonymous reads, credentials not proven",
prints a warning, and still exits `0`, the same way a plaintext Kafka check only
reports reachability. If the Registry rejects your credentials (401/403 on the
authenticated query), the check fails. With OAuth, `ping` first gets one
client-credentials token, with a time limit. Each HTTPS connection checks the
CA configured for it.

`ping` needs no external client. All checks share one five-second deadline,
which you can change with `--timeout SECONDS`. Colored terminals show a
spinner; plain output prints `[running]`. A failure includes a cleaned-up
message from the underlying client or connection error.

`ping` reports each service as `ok`, `failed`, or `skipped` (not attempted) and
exits `0` only when every attempted check is ok. If Kafka succeeds and the
Registry fails, the Kafka result is still printed and the Registry failure
follows on stderr (exit `1`). If Kafka fails, the Registry is not contacted and
is reported as skipped.

Scripts can read the same result as JSON or YAML with `-o json` or `-o yaml`;
`--quiet` cannot be combined with them:

```json
{
  "profile": "local",
  "healthy": true,
  "kafka": {"status": "ok", "transport": "verified TLS", "authentication": "scram-sha-512 authenticated", "proof": "sasl"},
  "registry": {"status": "ok", "provider": "confluent", "transport": "verified TLS", "proof": "basic authenticated read query validated", "warning": null}
}
```

A failed service carries `error` and `cause`; a skipped Registry carries
`reason`.

For scripts that need only the exit status, suppress all output with:

```bash
kantrip ping local --quiet
```

`-q` is the short form of `--quiet`. Either way, `ping` prints nothing to stdout
or stderr, whether it succeeds or fails, and exits with 0 or 1.

## First profile

Add a plaintext profile using the default local broker:

```bash
kantrip add local
```

Use TLS with each client's default trust store for a broker whose certificate
is issued by a trusted public CA:

```bash
kantrip add production \
  --bootstrap-server kafka.example.com:9093 \
  --transport tls
```

`add` selects TLS on its own when `--ca-file`, `--auth`, or a client
certificate is given, so the examples below omit `--transport tls`. An explicit
`--transport plaintext` with any of them still fails: credentials never travel
over plaintext. Without them, `add` defaults to plaintext.

On success, `add` and `edit` print the resulting connection, and `remove`
confirms the removal:

```text
Added profile 'production': kafka.example.com:9093, tls, no authentication
Updated profile 'production': kafka-2.example.com:9093, tls, scram-sha-512
Removed profile 'production'
```

For a private CA, pass a PEM certificate bundle. Kantrip validates it and
copies the certificates into the profile. At run time they're written only to
the private session directory:

```bash
kantrip add production-private-ca \
  --bootstrap-server kafka.internal.example:9093 \
  --ca-file ./cluster-ca.pem
```

The CA file must be a regular UTF-8 PEM file of at most 1 MiB. Certificate and
hostname verification can't be turned off. The Java Kafka commands need a
newer release for a custom CA than for default trust; see
[Compatibility](COMPATIBILITY.md#client-commands).

Add password authentication over TLS. Kantrip asks for the password at a
prompt that doesn't echo and stores it in the
[credential vault](#credential-vault), never in the profile or in command
arguments:

```bash
kantrip add production-scram \
  --bootstrap-server kafka.example.com:9093 \
  --auth scram-sha-512 \
  --username application
```

This works the same for `plain`, `scram-sha-256`, and `scram-sha-512`. Kantrip
asks for the password only when it creates the credential, or when you replace
`kafka.auth.password` explicitly:

```bash
kantrip edit production-scram --replace-secret kafka.auth.password
```

For mTLS, Kantrip copies the public certificate chain into the profile, and
stores the private key, plus its password if the key is encrypted, in the vault
after checking them:

```bash
kantrip add production-mtls \
  --bootstrap-server kafka.example.com:9093 \
  --auth mtls \
  --client-certificate-file ./client.crt \
  --client-key-file ./client.key
```

The certificate and key must be regular PEM files within a size limit, and
they must match. For an encrypted key, Kantrip asks for its password at a
prompt that doesn't echo.

OAuth uses the client-credentials grant. The broker and the token endpoint
each have their own CA:

```bash
kantrip add production-oauth \
  --bootstrap-server kafka.example.com:9093 \
  --ca-file ./kafka-ca.pem \
  --auth oauth \
  --oauth-token-url https://identity.example.com/oauth/token \
  --oauth-client-id kantrip-production \
  --oauth-scope kafka.read \
  --oauth-ca-file ./identity-ca.pem
```

Kantrip asks for the client secret at a prompt that doesn't echo. Repeat
`--oauth-scope` for several scopes; their order is kept. `edit` leaves OAuth
fields you don't mention alone; `--unset kafka.auth.oauth.scopes` and
`--unset kafka.auth.oauth.ca` remove them.

If a client already connects with a Java `client.properties` file or a
librdkafka configuration, import its Kafka and Registry connections instead of
typing them again:

```bash
kantrip add production-client --from-properties ./client.properties
```

Kantrip tells the two dialects apart by their keys: `sasl.jaas.config` or
`ssl.truststore.location` means Java, and `sasl.username` or `ssl.ca.location`
means librdkafka. Registry TLS keys (`schema.registry.ssl.*`) and Apicurio keys
are read only by Java serializers, so they mean Java too. A file that mixes the
dialects fails. A file with only keys both
share, such as `bootstrap.servers` and `security.protocol`, imports when Java
and librdkafka read it the same way. Java files follow Java's properties
syntax, with `\` escapes, `\uXXXX`, and continued lines. Kafka's Java tools read
them as ISO-8859-1, so write any other character as a `\uXXXX` escape.
librdkafka files are plain `key=value` lines with `#` comments.

The import reads `bootstrap.servers`, `security.protocol` (`PLAINTEXT`, `SSL`,
or `SASL_SSL`), and the broker CA and authentication below. Security keys need
an explicit `security.protocol`.

| Setting | Java | librdkafka |
| --- | --- | --- |
| Broker CA | `ssl.truststore.type=PEM` with `ssl.truststore.location` or `ssl.truststore.certificates` | `ssl.ca.location` or `ssl.ca.pem` |
| PLAIN, SCRAM-SHA-256, SCRAM-SHA-512 | `sasl.mechanism` and a `sasl.jaas.config` with `username` and `password` | `sasl.mechanism` or `sasl.mechanisms`, `sasl.username`, `sasl.password` |
| mTLS | `ssl.keystore.type=PEM`, `ssl.keystore.certificate.chain`, `ssl.keystore.key`, optional `ssl.key.password` | `ssl.certificate.location` or `ssl.certificate.pem`, `ssl.key.location` or `ssl.key.pem`, optional `ssl.key.password` |
| OAuth client credentials | `sasl.login.callback.handler.class` set to `OAuthBearerLoginCallbackHandler`, `sasl.oauthbearer.token.endpoint.url`, the client ID and secret as `sasl.oauthbearer.client.credentials.*` or as `clientId` and `clientSecret` JAAS options, optional scope, and the token endpoint's CA from the JAAS `ssl.truststore.*` options | `sasl.oauthbearer.method=oidc`, `sasl.oauthbearer.token.endpoint.url`, `.client.id`, `.client.secret`, optional `.scope`, and the token endpoint's CA from `https.ca.location` or `https.ca.pem` |

The file can also set one Registry, Confluent-compatible or native Apicurio.
The provider follows from the keys, and keys from both fail:

| Setting | Confluent | Apicurio |
| --- | --- | --- |
| URL | `schema.registry.url` | `apicurio.registry.url` |
| CA | `schema.registry.ssl.truststore.type=PEM` with `schema.registry.ssl.truststore.location` or `.certificates` | `apicurio.registry.tls.certificates` (inline PEM or comma-separated files), or `apicurio.registry.tls.truststore.type=PEM` with `apicurio.registry.tls.truststore.location` |
| Basic | `basic.auth.credentials.source=USER_INFO` and `basic.auth.user.info` as `USER:PASSWORD` | `apicurio.registry.auth.username` and `apicurio.registry.auth.password` |
| Fixed token | `bearer.auth.credentials.source=STATIC_TOKEN` and `bearer.auth.token` | Not supported |
| OAuth client credentials | `bearer.auth.credentials.source=OAUTHBEARER`, `bearer.auth.issuer.endpoint.url`, `.client.id`, `.client.secret`, optional `.scope`, `.logical.cluster`, and `.identity.pool.id` | `apicurio.registry.auth.service.token.endpoint`, `.client.id`, `.client.secret`, optional `.client.scope` |
| mTLS | `schema.registry.ssl.keystore.type=PEM`, `schema.registry.ssl.keystore.certificate.chain`, `schema.registry.ssl.keystore.key`, optional `schema.registry.ssl.key.password` | `apicurio.registry.tls.client-certificate` and `apicurio.registry.tls.client-key`, inline PEM or files, without a key password |

`basic.auth.*` and `bearer.auth.*` may also carry the `schema.registry.` prefix,
but not both spellings at once. Bare `ssl.*` keys always configure Kafka, never
the Registry. Both clients use the Registry's CA for its OAuth token endpoint
too, so the profile keeps the same CA for both. A Registry with authentication
or a CA needs an `https://` URL.

Relative PEM paths resolve against the file's directory. With
`--from-properties -`, which reads stdin, they must be absolute. Kantrip copies
the certificates into the profile and the secrets into the
[credential vault](#credential-vault), and keeps no path. Nothing prompts.
After importing secrets from a file, `add` reminds you on stderr that the file
still holds them, so you can delete it if nothing else needs it. Kantrip never
changes or deletes the file.

Options fill in what the file leaves out, such as `--bootstrap-server` when it
has no `bootstrap.servers`, `--description`, or a Registry.
`--bootstrap-server`, `--transport`, `--ca-file`, `--auth`, and `--username`
must match what the file sets, and other Kafka credential options fail when the
file sets `security.protocol`. Likewise, `--registry-provider`,
`--registry-url`, `--registry-ca-file`, `--registry-auth`, and
`--registry-username` must match the file's Registry, and the other Registry
credential options fail when it sets one. `--from-properties` can't be
combined with `--from-strimzi`.

Settings outside a connection, such as `acks`, `group.id`,
`client.dns.lookup`, or `auto.register.schemas`, are ignored, and `add` lists up to ten of their names on
stderr. These fail with exit status 2 and a message that names keys, never
values:

- other keys under `sasl.`, `ssl.`, `security.`, or `https.`, such as
  `ssl.protocol`
- `SASL_PLAINTEXT`, GSSAPI (Kerberos), JKS or PKCS12 stores, custom login or
  callback classes, unsecured JWTs, HTTP token endpoints, and disabled
  certificate or hostname verification
- other Registry connection keys, such as `bearer.auth.custom.provider.class`
  or `apicurio.registry.proxy.host`
- Registry credentials in the URL (`basic.auth.credentials.source=URL`),
  Kafka credential inheritance (`SASL_INHERIT`, `SASL_OAUTHBEARER_INHERIT`),
  custom credential providers, `apicurio.registry.tls.trust-all=true`, and a
  Registry with several authentications or URLs
- unfilled `{{ … }}` placeholders
- a repeated key, or a file larger than 1 MiB

Files from `confluent kafka client-config create`, such as `create java` or
`create python`, import as they are, Registry lines included. Without a Schema
Registry key, the Confluent CLI comments those lines out, so only Kafka is
imported.

If Strimzi manages the Kafka user, import the Secret its user operator
generated for a SCRAM-SHA-512 or TLS `KafkaUser` instead of copying credentials
by hand. Pipe it from `kubectl` so the Secret never lands on disk:

```bash
kubectl get secret application -n kafka -o yaml |
  kantrip add production-strimzi \
    --from-strimzi - \
    --bootstrap-server kafka.example.com:9093 \
    --ca-file ./cluster-ca.pem
```

`--from-strimzi FILE` reads a saved JSON or YAML Secret instead, leaves the file
unchanged, and reminds you on stderr that it still holds the credentials. A SCRAM Secret becomes `scram-sha-512` authentication for the
`KafkaUser`; a TLS Secret becomes mTLS with its `user.crt` and `user.key`. As
with the options above, the password or private key goes to the
[credential vault](#credential-vault) and the certificate into the profile.
Nothing prompts, and Kantrip never contacts Kubernetes.

The Secret names no brokers, so `--bootstrap-server` is required. Its `ca.crt`
is the clients CA that signed the user certificate, not the listener's CA, so
Kantrip ignores it. For a listener signed by the Strimzi cluster CA, pass the
`ca.crt` from the `CLUSTER-cluster-ca-cert` Secret with `--ca-file`. Other
options fill in what the Secret leaves out, such as `--description` or a
Registry. `--transport`, `--auth`, and `--username` must match the Secret, and
other Kafka credential options fail. `--from-strimzi` can't be combined with
`--from-properties`.

The input must be one `v1` Secret of at most 1 MiB with the
`strimzi.io/kind: KafkaUser` label that the operator adds. Anything else, such
as the `KafkaUser` resource itself, a list, several documents, or a Secret with
both SCRAM and TLS credentials, fails with exit status 2 and a message that
never repeats a value from the file.

Deleting an imported file doesn't erase its secrets. Copy-on-write file
systems, snapshots, SSD block remapping, backups, synced folders, editor
history, and search indexes can all keep a copy. Where you can, pipe the file
from whatever produces it and pass `-`, so it's never written:

```bash
op read 'op://Kafka/production/client.properties' |
  kantrip add production-client --from-properties -
kubectl get secret application -n kafka -o yaml |
  kantrip add production-strimzi --from-strimzi - \
    --bootstrap-server kafka.example.com:9093
```

Any command that prints the file works, including `pbpaste` on macOS or
`wl-paste` on Linux. A clipboard manager may keep the secret in its history, so
clear the clipboard afterwards. Once a file holding secrets has existed, the
only sure remedy is to rotate those credentials.

To give several brokers, repeat `-b/--bootstrap-server` or separate the
addresses with commas. Either way the order is kept and duplicates are
rejected:

```bash
kantrip add development \
  -b kafka-1.example.com:9092 \
  -b kafka-2.example.com:9092 \
  --description 'Development cluster' \
  --label environment=development \
  --label owner=platform \
  --registry-url http://registry.example.com:8081
```

`--registry-url` assumes a Confluent-compatible Registry. For native Apicurio,
say so and pass its Core Registry API v3 endpoint:

```bash
kantrip add development-apicurio \
  --bootstrap-server kafka-1.example.com:9092,kafka-2.example.com:9092 \
  --registry-provider apicurio \
  --registry-url http://registry.example.com:8080/apis/registry/v3
```

`--registry-provider` without `--registry-url` is invalid.

A secure Registry has its own CA and credentials, separate from Kafka's. For
example:

```bash
kantrip add registry-oauth \
  --registry-provider confluent \
  --registry-url https://registry.example.com \
  --registry-ca-file ./registry-ca.pem \
  --registry-auth oauth \
  --registry-oauth-token-url https://identity.example.com/oauth/token \
  --registry-oauth-client-id registry-client \
  --registry-oauth-scope registry.read \
  --registry-oauth-ca-file ./identity-ca.pem
```

Registry Basic auth, fixed Confluent bearer tokens, mTLS, and OAuth all take
their secrets from prompts that don't echo or from private-key files within a
size limit. Kafka and the Registry never share secrets or CA bundles.
`--unset registry.tls.ca`, `--unset registry.auth.oauth.ca`,
`--unset registry.auth.oauth.scopes`,
`--unset registry.auth.oauth.logical-cluster`, and
`--unset registry.auth.oauth.identity-pool-id` remove the matching field.

`add` never overwrites an existing profile.
`-l` is short for `--label KEY=VALUE`, which you can repeat. `edit` changes only
the fields you pass and keeps the profile's identity:

```bash
kantrip edit development \
  --bootstrap-server kafka-3.example.com:9092,kafka-4.example.com:9092 \
  --description 'Shared development cluster' \
  --label environment=development \
  --registry-url http://registry.example.com:8081
```

`edit --transport tls` turns on TLS with the client's default trust store.
`edit --ca-file PATH` replaces the custom CA of a TLS profile; add
`--transport tls` to switch a plaintext profile to TLS at the same time. To go
back to the default trust store, run `edit --unset kafka.tls.ca`; TLS stays on.
`--transport plaintext` removes the stored TLS settings. `--unset kafka.tls.ca`
and `--ca-file` can't be combined.

`edit` adds or updates labels, and can add a Registry to a profile that has
none. `--unset FIELD`,
which you can repeat, removes an optional field: `description`, `labels.KEY`,
`registry`, `kafka.tls.ca`, and the Kafka and Registry trust and OAuth fields
above. An unknown or required field fails with a list of the valid names.
Options you leave out keep their current values. `edit` needs at least one
option; `edit PROFILE` alone prints usage and exits with status 2.

Changing the Registry authentication type (for example `--registry-auth none`,
or from OAuth to Basic) drops all fields of the old type, and its stored
credentials are deleted once the change is committed. Changing the provider
requires a new Registry URL and keeps the current authentication if the new
provider supports it; otherwise `edit` changes nothing and asks you to pass
`--registry-auth`.

Remove one with:

```bash
kantrip remove development
```

`remove` asks for confirmation, and the confirmation applies to the exact
profile version (UUID and revision) it showed you. Pass `-y/--yes` to skip it.
Without a terminal, `remove` fails unless you pass `--yes`.

`add`, `edit`, and `remove` exit with:

- `0` when the change and its cleanup finished.
- `1` when the change ran but certainly wasn't committed.
- `2` for invalid options or values. Nothing changes, and the message says what
  to fix.
- `3` when the change was committed but cleanup or the check afterwards didn't
  finish. Look at `describe` and run `doctor --repair`; don't just repeat the
  command.
- `4` when Kantrip can't tell whether the change was committed. Stop any
  automatic retries and look at the local storage first.

If stdout breaks (for example, a closed pipe) after the change is saved, the
exit status is 3, as long as the process can still exit normally. A signal or
`SIGKILL` can end the process before it reports a status; check the profile and
run `doctor` before retrying. Kantrip can't guarantee a command runs exactly
once if the process is killed.

`kantrip list` prints nothing and succeeds when there are no profiles; on a
terminal it also prints a hint to stderr. Kantrip validates every profile each
time it reads or updates the database.

The human-readable list shows labels and a short profile ID, the first eight
characters of the profile's UUID, which never changes. Filter by an exact
label with `-l` or `--label`; with several filters, a profile must match all of
them:

```bash
kantrip list --label environment=development --label owner=platform
```

Use `--output json` or `--output yaml` (`-o` for short) for output you can
parse. With no profiles, you get an empty list.

## Profile workflow

```bash
kantrip list
kantrip describe local
kantrip describe local --output yaml
kantrip exec local -- kcat -L
```

`kantrip exec PROFILE COMMAND…` passes everything after COMMAND to it unchanged,
so `kantrip exec local kafka-topics --help` shows the tool's own help. The `--`
before COMMAND is optional; the examples keep it for clarity. Kantrip's own
options, such as `--color`, go before PROFILE.

`describe` prints sections for people by default. Its JSON and YAML output is
for reading, not a profile export you can import again. It shows every public
connection field and the profile's current revision, and leaves out secret
values and internal credential references. Kafka and the Registry use the same
`auth` shape: `type`, the public fields for that type (`username`, the
`clientCertificate` subject and expiry, or the `oauth` endpoint, client ID,
scopes, and token CA), and `credentials`, which lists each secret the profile
uses as `configured`:

```json
"auth": {
  "type": "scram-sha-512",
  "username": "app",
  "credentials": {"kafka.auth.password": "configured"}
}
```

`describe` never reads the vault, so it never prompts or unlocks anything.
Run `kantrip doctor` to check that each credential is really stored.

Without a command, `kantrip exec PROFILE` opens a Bash, Zsh, or Fish subshell,
whichever `SHELL` names, or Bash if `SHELL` is unset. Other shells fail with an
error that says so:

```bash
kantrip exec local
kantrip current
kcat -L
kafka-topics --list
exit
```

Sessions can't be nested, and detached children aren't supported, so exit one
session before starting another.

`kantrip current` prints the active profile, or says there isn't one. It's the
same as reading `KANTRIP_PROFILE`.

The subshell loads your usual startup files and history. Every supported
client gets a temporary wrapper, so you can run it without `kantrip exec`.
Kantrip disables any aliases, functions, and Fish abbreviations that would hide
a supported client, keeps its wrapper directory first on `PATH`, and removes
all of it when you exit. Nothing is installed permanently.

## Session supervision and recovery

A one-off command runs in its own POSIX process group. A Bash, Zsh, or Fish
subshell runs on a PTY, so typing, Ctrl-C, job control, and window resizing
behave normally. Kantrip exits with the child's exit code, or with
`128 + signal number` if a signal killed it.

Kantrip forwards SIGINT, SIGTERM, and SIGHUP to the process group or subshell.
If a second signal arrives, or the child is still alive five seconds later,
Kantrip sends SIGKILL. When Kantrip exits, it restores the terminal and its
signal handlers. Processes that daemonize or start a new POSIX session on
purpose aren't supported.

Session files live under `$XDG_RUNTIME_DIR/kantrip/sessions` when that runtime
directory is private and owned by you. Otherwise Kantrip uses a private
`kantrip-<uid>/sessions` directory in the system's temporary directory. Each
session holds a lock while it runs, and that lock, not the PID, decides whether
the session is still active.

Before each `exec`, Kantrip looks at up to 256 entries in that directory and
removes unlocked sessions older than five minutes once they pass validation.
To see the full state without changing anything, or to clean up what can be
cleaned up safely, run:

```bash
kantrip doctor
kantrip doctor --repair
```

Repair removes every stale session that passes validation. It leaves alone anything with a malformed marker, a
symlink, unsafe permissions, the wrong owner, or a path outside the session
directory. Active and recent sessions aren't touched. Paths are shown only with
`--verbose`.

## Displaying the active profile in your prompt

Your prompt can read `KANTRIP_PROFILE`, which is set only inside a
`kantrip exec PROFILE` subshell, so it doesn't need to run Kantrip at all.

Set up only the one that draws your prompt:

- Use **Starship** if Starship controls your prompt.
- Use **Powerlevel10k** if Powerlevel10k controls your prompt, even when it is
  installed through Oh My Zsh.
- Use **Zsh** for Zsh's own prompt, or for an Oh My Zsh theme that uses the
  standard `PROMPT` variable.
- Use **Bash** or **Fish** for their own prompt.

Kantrip loads your usual startup files, so these settings work inside the
session too.

### Choose a display style

The examples show the Apache Kafka glyph before the profile name. To use another
style, replace the glyph as each section describes:

| Style | Reference | Requirement |
| --- | --- | --- |
| Apache Kafka (default) | <img src="images/nf-md-apache-kafka.svg" alt="Nerd Font Apache Kafka glyph" height="16"> | A [Nerd Font](https://www.nerdfonts.com/) with `nf-md-apache_kafka` (`U+F100F`) |
| Kantrip magic staff | <img src="images/nf-md-magic-staff.svg" alt="Nerd Font magic staff glyph" height="16"> | A [Nerd Font](https://www.nerdfonts.com/) with `nf-md-magic_staff` (`U+F1844`) |
| Magic-wand emoji | 🪄 | An emoji fallback font |
| Text | `kantrip:` | None |

GitHub may render Nerd Font characters as boxes; the images show their terminal
appearance. See the [Nerd Fonts cheat sheet](https://www.nerdfonts.com/cheat-sheet)
for more glyphs.

### Starship

Add a custom module to `~/.config/starship.toml`:

```toml
[custom.kantrip]
command = 'printf %s "$KANTRIP_PROFILE"'
when = 'test -n "$KANTRIP_PROFILE"'
symbol = '󱀏 '
style = 'bold purple'
```

Like Starship's own modules, the custom module shows its `symbol` before its
output. For another style, set `symbol` to `'󱡄 '`, `'🪄 '`, or `'kantrip:'`.

Starship's default prompt includes custom modules. If you define a custom global
`format`, add `${custom.kantrip}` where the profile should appear.

### Zsh

For Zsh's own prompt, or an Oh My Zsh theme that uses the standard `PROMPT`
variable, add this to the end of `~/.zshrc`, after `source $ZSH/oh-my-zsh.sh`
when you use Oh My Zsh:

```zsh
kantrip_prompt_info() {
  [[ -n ${KANTRIP_PROFILE:-} ]] || return
  print -P -n '%F{magenta}󱀏 %f%F{cyan}'
  print -rn -- "$KANTRIP_PROFILE"
  print -P -n '%f '
}

setopt prompt_subst
PROMPT='$(kantrip_prompt_info)'"$PROMPT"
```

For another style, replace `󱀏 ` in the first `print` command with `󱡄 `, `🪄 `, or
`kantrip:`. If a theme or plugin sets `PROMPT` later in `~/.zshrc`, keep this
snippet after it.

### Powerlevel10k

Define a custom segment in `~/.p10k.zsh`:

```zsh
function prompt_kantrip() {
  [[ -n ${KANTRIP_PROFILE:-} ]] || return
  p10k segment -f 5 -i '󱀏' -t "${KANTRIP_PROFILE}"
}
```

Then add `kantrip` to either `POWERLEVEL9K_LEFT_PROMPT_ELEMENTS` or
`POWERLEVEL9K_RIGHT_PROMPT_ELEMENTS` in the same file.

The glyph is the segment's icon (`-i`), so Powerlevel10k places it like its
other icons: before the profile in the left prompt and after it in the right
prompt, unless `POWERLEVEL9K_ICON_BEFORE_CONTENT` says otherwise. For another
style, set the icon to `'󱡄'` or `'🪄'`; for text, remove `-i '󱀏'` and use
`-t "kantrip:${KANTRIP_PROFILE}"`.

### Bash

Add this to the end of `~/.bashrc`:

```bash
PS1='${KANTRIP_PROFILE:+󱀏 $KANTRIP_PROFILE }'"$PS1"
```

For another style, replace `󱀏 ` with `󱡄 `, `🪄 `, or `kantrip:`.

### Fish

Add this to `~/.config/fish/config.fish`:

```fish
functions --copy fish_prompt kantrip_original_prompt
function fish_prompt
    set -q KANTRIP_PROFILE; and printf '󱀏 %s ' $KANTRIP_PROFILE
    kantrip_original_prompt
end
```

For another style, replace `󱀏 ` with `󱡄 `, `🪄 `, or `kantrip:`.

### Verify the prompt

Start a new shell or reload the relevant prompt configuration, then run:

```bash
kantrip exec local
```

The profile should appear in the subshell and disappear after `exit`.

## Supported command-line tools

Inside `kantrip exec`, Kantrip configures these tools for the profile and
rejects arguments that would override it. It tells you about missing clients
but doesn't install them.

A client older than the minimum in
[Compatibility](COMPATIBILITY.md#client-commands), or one whose version Kantrip
can't read, doesn't start, and the error names the release to install.

### kcat

Kantrip points kcat's `KCAT_CONFIG` at the session's private librdkafka
properties file.

```bash
kantrip exec local -- kcat -L
kantrip exec local -- kcat -C -t orders
kantrip exec local -- kcat -P -t orders
kantrip exec local -- kcat -C -t avro-orders -s value=avro
```

With `-s avro`, `-s key=avro`, or `-s value=avro`, Kantrip passes the
profile's Confluent-compatible Registry URL with `-r`. kcat doesn't work with
native Apicurio profiles or with Registry authentication (Basic, a fixed
token, mTLS, or OAuth). Other modes don't need a Registry. Kantrip rejects `-b`,
`-F`, `-r`, and every `-X` property except `group.id` and
`broker.address.family`.

### Apache Kafka and Confluent Kafka commands

Kantrip recognizes Apache Kafka's `.sh` commands and Confluent Platform's
unsuffixed equivalents:

```bash
kantrip exec local -- kafka-topics --list
kantrip exec local -- kafka-console-producer --topic orders
kantrip exec local -- kafka-console-consumer.sh --topic orders --from-beginning
kantrip exec local -- kafka-consumer-groups --list
kantrip exec local -- kafka-configs --describe --entity-type topics --entity-name orders
kantrip exec local -- kafka-acls --list
kantrip exec local -- kafka-broker-api-versions
```

Kantrip adds `--bootstrap-server` and a private Java client properties file:
`--consumer.config` for console consumers, `--producer.config` for console
producers, and `--command-config` for the admin commands. You can't override
these, or pass older connection options instead. Console consumers accept
`group.id` through `--consumer-property`; the other client property options and
connection properties are rejected, as
[Runtime options](COMPATIBILITY.md#runtime-options) lists. Use the `.sh` names with
Apache Kafka archives and the unsuffixed names with Confluent Platform.


### Additional Confluent Schema Registry console clients

Confluent Platform supplies six unsuffixed Avro, JSON Schema, and Protobuf
producer and consumer scripts:

```bash
kantrip exec local -- kafka-avro-console-producer --topic orders \
  --property value.schema='{"type":"string"}'
kantrip exec local -- kafka-avro-console-consumer --topic orders --from-beginning
kantrip exec local -- kafka-json-schema-console-producer --topic orders \
  --property value.schema='{"type":"string"}'
kantrip exec local -- kafka-json-schema-console-consumer --topic orders --from-beginning
kantrip exec local -- kafka-protobuf-console-producer --topic orders \
  --property value.schema='syntax = "proto3"; message Order { string id = 1; }'
kantrip exec local -- kafka-protobuf-console-consumer --topic orders --from-beginning
```

Each gets the profile's bootstrap servers, a private Java client file, and
`schema.registry.url`. Options that would change the connection or the Registry
endpoint are rejected.

They need a Registry with the Confluent provider, with no authentication or
with Basic, a fixed token, mTLS, or OAuth. Without a Registry, or with a native
Apicurio one, they fail before starting.

### Kaskade

Kantrip passes a private INI to Kaskade `admin`, `consumer`, and `producer`
through `--config-file`. Kaskade 6.0.0 is the minimum.

```bash
kantrip exec local -- kaskade admin
kantrip exec local -- kaskade consumer --topic orders
kantrip exec local -- kaskade consumer --topic avro-orders --earliest -v registry
kantrip exec local -- kaskade producer --topic avro-orders -v registry
```

The first command becomes:

```bash
kaskade admin --config-file /tmp/kantrip-SESSION/kaskade.ini
```

The default INI holds the Kafka properties. A Registry serializer or
deserializer (`-k registry` or `-v registry`) switches to a second INI with a
`[registry]` section for the profile's provider. Kantrip rejects `-b`,
`--bootstrap-server`, `--config-file`, `--aws`, `--kafka`, and `--registry`, with
two exceptions: the two `--kafka` settings listed in
[Runtime options](COMPATIBILITY.md#runtime-options), and the producer's `--registry`
properties that choose or register a schema, such as `use.schema.id` or
`auto.register.schemas`, globally or scoped with `key.` or `value.`.

Through Kantrip, Kaskade produces and decodes Avro, JSON Schema, and Protobuf
with both Confluent Schema Registry and native Apicurio Registry. Native
Apicurio uses its default `contentId` framing, because Kantrip only configures
the Registry URL. A Registry with a fixed token makes Kaskade's Registry
serializers fail before launch.

When `kaskade consumer` or `kaskade producer` uses a Registry with OAuth, Kantrip
removes `SSL_CERT_FILE` and `SSL_CERT_DIR` for that process. For a Confluent
Registry whose token endpoint has its own CA, it then sets `SSL_CERT_FILE` to a
private bundle of the system CAs plus that CA, because the Confluent Python
token client ignores the Registry's CA setting. Every HTTPS client inside that
Kaskade process sees the bundle.

### kaf

Kantrip gives [kaf](https://github.com/birdayz/kaf) a private configuration with
one cluster, `kantrip`, built from the profile, and selects it with `--config`:

```bash
kantrip exec local -- kaf topics
kantrip exec local -- kaf consume orders --offset oldest
echo hello | kantrip exec local -- kaf produce orders
kantrip exec local -- kaf groups
```

The first command becomes:

```bash
kaf --config /tmp/kantrip-SESSION/kaf.yaml topics
```

Kantrip supports kaf 1.0 and later. Kafka OAuth profiles fail before launch,
because [kafui](#kafui) reads the same configuration and its token client can't
use the profile's token-endpoint CA. An encrypted mTLS key is decrypted into a
private session file, because kaf can't read encrypted keys.

kaf reads a secret that starts with `env:`, `cmd:`, `keyring:`, or
`k8s-secret:` as a reference to resolve, so a profile whose Kafka or Registry
password starts with one of them fails before kaf launches.

Kantrip rejects the options that pick another connection: `--config`,
`-b`/`--brokers`, `-c`/`--cluster`, `--schema-registry`, `--via`,
`--kube-context`, and `--kube-namespace`. It also rejects every `kaf config`
command, `kaf k8s`, which discovers clusters in Kubernetes, `kaf desktop`, which
starts an app outside the session, and `kaf mcp install`, which would save the
session's private configuration in another client's settings. kaf also reads
`KAF_*` variables, such as `KAF_BROKERS` or `KAF_CLUSTER`, so Kantrip removes
them before kaf starts. Your own `~/.kaf/config` is never read or changed.

Outside Kantrip, kaf keeps a cache of the records it reads in your cache
directory. Kantrip turns that cache off for the session's cluster, so the
records a session reads never reach it, whatever `--cache` says, and
`kaf cache warm` fails. `kaf cache ls` and `kaf cache clear` still show and
remove records kaf cached outside Kantrip.

When the profile has a Registry, kaf decodes Avro records in `consume` and
encodes JSON input as Avro with `produce --avro-schema-id`:

```bash
echo '{"id":"42"}' | kantrip exec local -- kaf produce orders --avro-schema-id 7
```

kaf reaches the Registry with the system CA store, so it supports a
Confluent-compatible Registry with no authentication or Basic, over HTTP or
HTTPS that the system trusts. Any other Registry profile makes every kaf command
fail before launch: Apicurio's native API, a custom Registry CA, fixed token,
mTLS, or OAuth.

### kcl

Kantrip gives [kcl](https://github.com/twmb/kcl) a private TOML configuration
built from the profile and selects it with `KCL_CONFIG_PATH`. The command line
is not changed:

```bash
kantrip exec local -- kcl topic list
kantrip exec local -- kcl consume orders --offset :end
echo hello | kantrip exec local -- kcl produce orders
kantrip exec local -- kcl group list
```

Kafka OAuth profiles fail before launch, because kcl has no OAuth mechanism. An encrypted mTLS key is decrypted into a private session file,
because kcl can't read encrypted keys.

Kantrip rejects `-B`/`--bootstrap-servers`, `-R`/`--registry`,
`-C`/`--profile`, `--config-path`, `--no-config-file`, `--config-env-prefix`,
and every `kcl profile` and `kcl myconfig` command. `-X`/`--config-opt` accepts only
`broker_timeout`, `dial_timeout`, `retry_timeout`, `help`, and `list`; every
other key would change the connection. kcl also reads `KCL_*` variables, such
as `KCL_SEED_BROKERS` or `KCL_PROFILE`, so Kantrip removes them before kcl
starts. Your own kcl configuration file is never read or changed.

When the profile has a Registry, `kcl registry` commands use it, `consume
--decode` decodes records, and `produce --schema` encodes JSON input:

```bash
kantrip exec local -- kcl registry subject list
kantrip exec local -- kcl consume orders --decode=value
echo '{"id":"42"}' | kantrip exec local -- kcl produce orders --schema id:7
```

kcl supports a Confluent-compatible Registry with no authentication, Basic, a
fixed token, or mTLS, with system trust or the profile's custom CA. OAuth and
Apicurio's native API make every kcl command fail before launch.

### kafui

[kafui](https://github.com/Benny93/kafui) is a terminal UI for Kafka. It reads
kaf's configuration format, so Kantrip gives it the same private configuration
as [kaf](#kaf), with one cluster, `kantrip`, and selects it with `--config`:

```bash
kantrip exec local -- kafui
kantrip exec local -- kafui --read-only --resource consumer-groups
kantrip exec local -- kafui health
kantrip exec local -- kafui get brokers
```

The first command becomes:

```bash
kafui --config /tmp/kantrip-SESSION/kaf.yaml
```

kafui also reads its own settings from `~/.config/kafui/config.yaml`, which can
define complete clusters with credentials, and preferences from
`$XDG_CONFIG_HOME/kafui`. Kantrip runs it with `HOME` and `XDG_CONFIG_HOME`
pointing to an empty private directory in the session, so your `~/.kaf/config`
and kafui settings are never read or changed, and none of your clusters join
the session. The theme, keybindings, permission profiles, and audit log from
your kafui settings don't apply inside a session either, and kafui uses its
defaults instead, including its startup check for a newer release, which asks
the GitHub API. Anything kafui writes
there, such as its log, is readable only by you and is deleted with the session.

Kantrip rejects `--config`, `-b`/`--brokers`, `-c`/`--cluster`, and
`--schema-registry`. Kafka OAuth profiles fail before launch, as with kaf, and
an encrypted mTLS key is decrypted into a private session file. A password that
kaf would read as a secret reference fails before kafui launches too, because
both read the same configuration.

With a Registry, kafui lists schemas and decodes Avro records. It reaches the
Registry with the system CA store, so it supports a Confluent-compatible
Registry with no authentication or Basic, over HTTP or HTTPS that the system
trusts. Any other Registry profile makes every kafui command fail before launch:
Apicurio's native API, a custom Registry CA, fixed token, mTLS, or OAuth.

## Profile storage

Profiles live in a private local database. Change them with `add`, `edit`, and
`remove` rather than editing the database directly.

Kantrip looks for the database in this order:

1. `KANTRIP_DATABASE`.
2. `$XDG_DATA_HOME/kantrip/profiles.db`.
3. `~/.local/share/kantrip/profiles.db`.

The directory is readable only by you (`0700`), and so is the database
(`0600`). Before writing, Kantrip checks that SQLite runs in WAL mode with FULL
synchronization, and on macOS also with `fullfsync`. After creating a database
or a migration backup, Kantrip syncs its directory before reporting success.
All of this assumes a
local filesystem. Network filesystems, cloud-synced folders, and restored or
copied databases that something else writes to at the same time aren't
covered.

The first `add` creates the database; commands that only read never do.
Kantrip rejects unsafe permissions, corrupt contents, and database versions it
doesn't support. Backups hold references to credentials, not the credentials,
so they can't bring back a value that was deleted after the backup. Restoring
the database without the matching vault isn't supported. Instead of deleting or
making up references, use `doctor` to see which credentials are missing and
`edit --replace-secret` to store them again. Keep your existing data until
you've followed the recovery steps Kantrip prints; it never resets anything on
its own.

A profile can have one Registry. To use Apicurio's Confluent-compatible API with the Confluent
console clients, kcat Avro, or Kaskade:

```bash
kantrip add compatible \
  --bootstrap-server kafka.example.com:9092 \
  --registry-provider confluent \
  --registry-url http://registry.example.com:8080/apis/ccompat/v7
```

For native Apicurio with Kaskade, use `--registry-provider apicurio` and the
`/apis/registry/v3` endpoint. If you need both APIs, create two profiles with
the same Kafka connection. [Compatibility](COMPATIBILITY.md) lists which
clients and formats each API works with.

## Credential vault

Kantrip keeps passwords, private keys, tokens, and client secrets in its own
vault named `kantrip`, not in your login keychain or default keyring, so your
login alone does not unlock them. The operating system owns the vault password:
Kantrip never reads, stores, or passes it. Each item is labeled like
`Kantrip kafka/password (profile UUID)`. `kantrip list` shows the first eight
characters of that UUID, and `kantrip describe PROFILE` shows all of it. In
scripts, look it up in structured output:

```bash
kantrip list -o json | jq -r '.[] | select(.id == "PROFILE-UUID") | .name'
```

Delete credentials with `kantrip remove` or replace them with `kantrip edit`,
not in the vault itself, or the profile can no longer connect.

Only commands that need a credential open the vault: `add` and `edit` when they
store a secret, `remove` of a profile with credentials, `exec`, `ping`, and
`doctor`. `list`, `describe`, `current`, and `--help` never touch it. A running
`kantrip exec` command or shell keeps working after the vault locks, because it
already has its credentials.

The first command that stores a credential creates the vault, and a locked
vault is unlocked when a command needs it. Both ask for the vault password, so
run them in a terminal. Choose a password that differs from your login
password. Without a terminal, such as in a script, a scheduled job, or CI, a
missing or locked vault fails at once with guidance instead of waiting.

If you delete the vault, every credential in it goes too. Profiles that stored
credentials in it then fail with guidance until you store each one again with
`kantrip edit PROFILE --replace-secret FIELD`, which creates a new vault;
`kantrip describe PROFILE` lists the fields.

### macOS vault

The vault is a keychain file, `~/Library/Keychains/kantrip.keychain-db`. When
Kantrip creates it, macOS asks for the new password twice on the terminal:

```text
Kantrip keeps credentials in its own keychain, ~/Library/Keychains/kantrip.keychain-db.
Choose a password for it. Kantrip never sees or stores this password; macOS asks for it again after 15 idle minutes and after sleep.
password for new keychain:
retype password for new keychain:
```

An empty password is refused and the new vault is removed. Kantrip adds the vault to Keychain Access.
Long values, such as private keys, are split into several items marked
`part 1 of 2`.

The vault locks after 15 idle minutes and when the Mac sleeps. To change that,
select the `kantrip` keychain in Keychain Access and choose Edit > Change
Settings for Keychain "kantrip". `kantrip doctor` shows the current setting
while the vault is unlocked.

When the vault is locked, commands ask for its password on the terminal:

```text
Kantrip vault ~/Library/Keychains/kantrip.keychain-db is locked.
password to unlock /Users/you/Library/Keychains/kantrip.keychain-db:
```

You get three attempts; Ctrl-C cancels and leaves the vault locked. To use the
vault from a script, unlock it beforehand from a terminal:

```bash
security unlock-keychain ~/Library/Keychains/kantrip.keychain-db
```

Delete the vault with:

```bash
security delete-keychain ~/Library/Keychains/kantrip.keychain-db
```

If the vault file disappears some other way, `kantrip doctor --repair` removes its leftover
Keychain Access entry.

Pre-release versions stored credentials in the login keychain under the service
name `kantrip`, and Kantrip no longer reads them. After you add your profiles
again, delete those items in Keychain Access (search the login keychain for
`kantrip`), or run this command until it reports that the item could not be
found:

```bash
security delete-generic-password -s kantrip ~/Library/Keychains/login.keychain-db
```

### Linux vault

The vault lives in your desktop's Secret Service. GNOME, COSMIC, and other
desktops that run GNOME Keyring keep it as the keyring `kantrip`
(`~/.local/share/keyrings/kantrip.keyring`); KDE Plasma keeps it as the wallet
`kantrip` (`~/.local/share/kwalletd/kantrip.kwl`). Kantrip refuses other Secret
Service providers, such as KeePassXC. Manage the vault in Passwords and Keys
(Seahorse) on GNOME or in KDE Wallet Manager on KDE.

Password windows are desktop windows, never terminal prompts. Kantrip prints
what the window is for and waits up to 60 seconds; after that it fails. GNOME
closes the window then; KDE leaves it open, so cancel it. When Kantrip creates
the vault:

```text
Kantrip keeps credentials in its own keyring, 'kantrip'.
Choose a password for it in the window on your desktop; Kantrip waits up to 60 seconds. Kantrip never sees or stores this password.
```

On GNOME, an empty password is refused and the new keyring is removed. On KDE,
choose **Classic** in the wallet wizard, which preselects GPG encryption.
Kantrip refuses a GPG-encrypted vault: a new one is removed after the wizard,
and an existing one is never opened. GPG wallets ask for your key's passphrase
in GnuPG's own window, which Kantrip can neither time out nor close, which
blocks every application that uses KDE Wallet while it waits, and whose
passphrase cache reopens the vault for up to two hours without asking. If your
vault is a GPG wallet, `doctor` warns about it: delete the `kantrip` wallet in
KDE Wallet Manager, log out and back in, and store your credentials again with
`kantrip edit PROFILE --replace-secret FIELD`, choosing Classic.

When the vault is locked, commands print
`Kantrip vault PATH is locked. Enter its password in the window on your desktop`
and the desktop shows the unlock window. Cancel it and the command fails with
the vault still locked. The window needs an unlocked desktop session: over SSH
without a desktop login, or while the screen is locked, it cannot be shown and
the command says so at once. To use the vault from a script, unlock the
`kantrip` keyring or wallet beforehand in Passwords and Keys or KDE Wallet
Manager. A vault that the desktop opens without asking for a password, as
described below, is used even without a terminal.

Neither desktop locks the vault on a timer by default:

- **GNOME and COSMIC** keep it unlocked until you log out, including while the
  screen is locked and after suspend. Lock it yourself in Passwords and Keys.
- **KDE** keeps it open until you log out unless you enable System Settings >
  KDE Wallet > Close when unused for, which takes effect at your next login.
  Neither KDE option closes it on suspend.

`kantrip doctor` reports whether the vault is locked; Linux has no lock setting
for it to report.

Two desktop settings undo the vault's protection, and Kantrip warns about both:

- GNOME's unlock window offers **Automatically unlock this keyring whenever I'm
  logged in**. Leave it unticked: it stores the vault password in your login
  keyring, so your login opens the vault again. When the vault opens without
  asking for its password, the command warns on the terminal and `doctor`
  reports it. To undo it, delete `Unlock password for: kantrip` from the Login
  keyring in Passwords and Keys.
- Never make the vault your **default** keyring or wallet: other applications
  would store their secrets in it. `doctor` warns when it is. On a KDE install
  where no application has opened a wallet yet, the first wallet opened becomes
  the default; Kantrip restores your previous default right away.

Delete the vault by deleting the `kantrip` keyring in Passwords and Keys, or the
`kantrip` wallet in KDE Wallet Manager. On KDE, log out and back in before you
store credentials again: KDE keeps listing a deleted wallet until then.

Pre-release versions stored credentials in the default keyring or wallet, and
Kantrip no longer reads them. After you add your profiles again, delete them
with `secret-tool` (package `libsecret-tools` on Debian and Ubuntu), which
matches only those old items:

```bash
secret-tool clear service kantrip application 'Python keyring library'
```

## Application environment from `kantrip exec`

Kantrip sets these variables only for the programs it starts, never in your
own shell. Kafka has no standard environment variables shared across
languages, so Kantrip passes no connection values such as broker addresses or
credentials as variables. Your application reads one of the private config
files below instead, which hold the whole connection. `KANTRIP_*` is reserved
for Kantrip.

Subshells and programs Kantrip has no adapter for get the config file
variables and the session variables. A supported client run as a one-off
command, such as `kantrip exec local -- kcat -L`, gets the session variables
and just the file it reads, through its usual option or variable. Some clients
also get variables of their own, described in their sections: [kcat](#kcat)
gets `KCAT_CONFIG`, [kaf](#kaf) runs without `KAF_*` variables, [kafui](#kafui)
runs with a private `HOME` and `XDG_CONFIG_HOME`, [kcl](#kcl) gets
`KCL_CONFIG_PATH`, and [Kaskade](#kaskade) Registry OAuth gets `SSL_CERT_FILE`.
With OAuth, only the Java tools get `KAFKA_OPTS` and `SCHEMA_REGISTRY_OPTS`.

### Environment precedence

For a one-off command, Kantrip passes on your other exported variables,
removes every `KAFKA_*`, `SCHEMA_REGISTRY_*`, and `APICURIO_*` variable, and then
adds only the variables described above. It also removes `JAVA_TOOL_OPTIONS`,
`JDK_JAVA_OPTIONS`, and `_JAVA_OPTIONS`, so JVM options can't swap in a
different connection; `KAFKA_OPTS` and `SCHEMA_REGISTRY_OPTS` are removed with
their prefixes and set again only for OAuth, as the tables below describe.
Without a Registry, none of the Registry variables are set.

A subshell runs your usual startup files first. Then Kantrip removes the
reserved variables again, sets its own values back exactly, and puts its
wrappers first on `PATH`, so the profile wins over anything your startup files
set by accident. The kcat wrapper sets `KCAT_CONFIG` itself when it starts
kcat. Startup files and the programs you run are still trusted: they can read
or change other variables on purpose.

### Kafka variables

| Variable | Meaning |
| --- | --- |
| `KAFKA_JAVA_CONFIG_FILE` | Private Java client properties (`java.properties`) with the whole Kafka connection, credentials included |
| `KAFKA_LIBRDKAFKA_CONFIG_FILE` | Private librdkafka properties (`librdkafka.properties`) with the same connection, for librdkafka-based clients |
| `KAFKA_OPTS` | Set only when Kafka or a Confluent Registry uses OAuth: `-Dorg.apache.kafka.sasl.oauthbearer.allowed.urls=` with the token endpoint URLs, which Kafka's Java clients require before they call a token endpoint |

### Registry variables

The Registry variables are set only for the profile's provider, and their
files hold the Registry settings the profile needs, credentials included. A
Confluent-compatible Registry gets one file per client family, like Kafka:
Java properties that also carry the Kafka connection, because Confluent's Java
serializers read one combined configuration, and Registry-only properties for
librdkafka-based clients. Their keys match the `[registry]` section of
Kaskade's config file. A native Apicurio Registry gets one file. Kantrip leaves
a Registry-only file empty when its format can't describe the profile, as for
an Apicurio Registry with an encrypted client key.

| Variable | Meaning |
| --- | --- |
| `SCHEMA_REGISTRY_JAVA_CONFIG_FILE` | Private Java properties (`schema-registry-java.properties`) with the Kafka connection and the `schema.registry.*` settings of Confluent's Java serializers |
| `SCHEMA_REGISTRY_LIBRDKAFKA_CONFIG_FILE` | Private Registry properties (`schema-registry-librdkafka.properties`): `provider=confluent`, `url`, then `ssl.ca.location`, `ssl.certificate.location`, and `ssl.key.location` when the profile has them, and `basic.auth.*` or `bearer.auth.*` for Basic, fixed-token, or OAuth authentication |
| `SCHEMA_REGISTRY_OPTS` | The same value as `KAFKA_OPTS`, set under the same condition, for Confluent's Schema Registry console scripts |
| `APICURIO_REGISTRY_CONFIG_FILE` | Private Registry properties (`apicurio-registry.properties`): `provider=apicurio`, `apicurio.registry.url`, then `apicurio.registry.tls.*` and `apicurio.registry.auth.*` when the profile has them |

### Kantrip session metadata

| Variable | Meaning |
| --- | --- |
| `KANTRIP_PROFILE` | Selected profile display name |
| `KANTRIP_SESSION_ID` | Opaque session identifier |
| `KANTRIP_SESSION_DIR` | Private temporary session directory |

In your own programs, read the generated config files, and never log the whole
environment or the files' contents.

## Output and color

Commands write results to stdout and messages to stderr. `--color` decides
whether they are styled:

- `--color always` always styles, even when output is redirected.
- `--color never` never styles.
- `--color auto`, the default, checks these in order and stops at the first
  match:
  1. `NO_COLOR` set to a non-empty value turns styling off.
  2. `FORCE_COLOR` set to a non-empty value turns styling on.
  3. `TERM=dumb` turns styling off.
  4. Otherwise each stream is styled only when it is a terminal.

The global and command-local forms are equivalent:

```bash
kantrip --color never list
kantrip list --color never
kantrip --color always list | less -R
```

JSON and YAML output is syntax-highlighted when styling is on, and plain
otherwise.

Sensitive values are masked before any styling is applied. Styling never
changes the exit status, and color never carries information you'd miss
without it.

## Agent skill and cheatsheet

The [agentskills](https://github.com/sauljabin/agentskills) repository has a
`kantrip` skill that teaches coding agents such as Claude Code, Codex, or Cursor
to use Kantrip. Install it with the [skills](https://www.skills.sh/) CLI:

```bash
skills add sauljabin/agentskills --skill kantrip
```

The [cheatsheets](https://github.com/sauljabin/cheatsheets) repository has a
`kantrip` sheet with common commands for the [cheat](https://github.com/cheat/cheat)
CLI. After installing the cheatsheets as their README describes, run
`cheat kantrip`.
