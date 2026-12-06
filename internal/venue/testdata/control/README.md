# Venue negative control

Build on the approved, attested Linux venue from the module root. Use a fresh private temporary directory for `out`:

```sh
out=$(mktemp -d)
```

Build the default fixture:

```sh
go test -c -o "$out/default.test" ./internal/venue/testdata/control
```

Build the process-tag fixture separately:

```sh
go test -c -tags process -o "$out/process.test" ./internal/venue/testdata/control
```

Build the process and rehearsal fixture separately as well:

```sh
go test -c -tags process,rehearsal -o "$out/process-rehearsal.test" ./internal/venue/testdata/control
```

Build the process and containment fixture separately as well:

```sh
go test -c -tags process,containment -o "$out/process-containment.test" ./internal/venue/testdata/control
```

The remote control harness invokes each binary directly with `MODEL_GATEWAY_VENUE_SENTINEL` set to a fresh, nonexistent path in that directory. Each build has exactly one sentinel test, which writes `default\n`, `process\n`, `process,rehearsal\n` or `process,containment\n`, respectively. Each build is also run with coverage (`-cover -coverpkg=./internal/venue`). A missing attestation must instead produce exactly `not a test venue: attestation missing` and a newline on stderr, exit 97, write nothing on stdout, and leave the sentinel and every coverage file absent. Never build or run these controls on the developer machine.
