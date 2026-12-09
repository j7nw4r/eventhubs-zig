# Authentication

The SDK supports two credential paths. The connection-string path is the
quickest start; the Entra ID path is the production shape, because a
connection-string key is a shared secret that cannot be scoped by role.

Both paths end at the same `Credential` interface, and the CBS
authorization layer of the client works identically on top of either.

## SAS with a connection string

The connection string carries the endpoint, the policy name, and the policy
key:

```
Endpoint=sb://{namespace}.servicebus.windows.net/;EntityPath={hub};SharedAccessKeyName={policy};SharedAccessKey={key}
```

A pre-formed `SharedAccessSignature` works the same way: set it as the
`SharedAccessSignature` key instead of the key pair, and the SDK validates
the token, returns it verbatim, and re-signs nothing. The token expires
with its own `se` claim.

Parser rules that callers rely on:

- Keys are case-insensitive; each `key=value` splits on the first `=` only,
  so base64 padding and pre-formed signatures survive.
- `Endpoint`, `SharedAccessKeyName`, `SharedAccessKey`,
  `SharedAccessSignature`, and `EntityPath` are the recognized keys;
  unknown keys are ignored.
- The hub name comes from `EntityPath`. An explicit hub name that
  conflicts with `EntityPath` is an error, not a silent precedence.
- `UseDevelopmentEmulator=true` moves the client to plain TCP on port 5672
  for the local emulator. The emulator does not check the SAS signature,
  so any key value works there.

Build the client with the parsed string:

```zig
var client = try eventhubs.Client.fromConnectionString(gpa, io, conn_str, .{});
```

The SAS signer signs the CBS audiences with a token that is valid for one
hour and refreshes through CBS ahead of expiry. The connection string
itself is read for the duration of the call and never stored.

## Entra ID

The Entra ID path trades the shared key for a Microsoft Entra token. The
module ships two credentials, both implementing the `Credential`
interface, and both hand the client a token the CBS layer caches and
refreshes:

- `ClientSecretCredential`: a service principal with a client secret.
- `EnvironmentCredential`: the same service-principal triple, read from
  the `AZURE_TENANT_ID`, `AZURE_CLIENT_ID`, and `AZURE_CLIENT_SECRET`
  environment variables. Zig hands the process environment to the program,
  not to libraries, so `init` takes the environment in as an argument.

```zig
const cred = try eventhubs.client_secret_credential.ClientSecretCredential.init(
    gpa,
    io,
    "00000000-0000-0000-0000-000000000000", // tenant id
    "11111111-1111-1111-1111-111111111111", // client id
    secret, // read from a secret store, never hard-coded
    "https://myns.servicebus.windows.net/.default",
);

var client = try eventhubs.Client.init(
    gpa,
    io,
    "myns.servicebus.windows.net",
    "my-hub",
    cred.credential(),
    .{},
);
```

`EnvironmentCredential.init(gpa, io, environ)` takes the process
environment instead of the three fields and requires all three
`AZURE_*` variables to be present.

The token exchange POSTs to the Entra token endpoint, and the CBS layer
caches and refreshes the token ahead of expiry. The token value never
reaches a log line or an error text.

## Which path to use

| Situation | Path |
|---|---|
| Local emulator | connection string with `UseDevelopmentEmulator=true` |
| Quick start, a shared namespace | connection string with a policy key |
| Production, role-scoped access | Entra ID (`ClientSecretCredential` or `EnvironmentCredential`) |