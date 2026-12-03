# Java System Adapter Template

This template is a minimal JSON-RPC 2.0 system adapter for SpiceBench.

Runtime target: Java `25` (latest LTS).

Implemented methods:

- `setup`
- `teardown`
- `metrics`
- `rpc.methods`

The same JSON-RPC dispatcher is used by both transports:

- stdio (line-delimited JSON-RPC requests)
- HTTP (POST to `/jsonrpc` by default)

## Run

### Stdio mode

```bash
mvn -f system-adapters/templates/java/pom.xml -q compile exec:java -Dexec.mainClass=com.spicebench.template.AdapterServer -Dexec.args="--transport stdio"
```

### HTTP mode

```bash
mvn -f system-adapters/templates/java/pom.xml -q compile exec:java -Dexec.mainClass=com.spicebench.template.AdapterServer -Dexec.args="--transport http --host 127.0.0.1 --port 8080 --path /jsonrpc"
```

## Use with SpiceBench

### Stdio transport

```bash
spicebench run \
  --scenario tpch \
  --system-adapter-name java-template \
  --system-adapter-stdio-cmd mvn \
  --system-adapter-stdio-args "-f system-adapters/templates/java/pom.xml -q compile exec:java -Dexec.mainClass=com.spicebench.template.AdapterServer -Dexec.args='--transport stdio'"
```

### HTTP transport

```bash
spicebench run \
  --scenario tpch \
  --system-adapter-name java-template \
  --system-adapter-http-url http://127.0.0.1:8080/jsonrpc
```

## Notes

- `setup` returns a placeholder FlightSQL connection in `db_kwargs` and receives dataset definitions to create/register benchmark tables.
- Update `setup` to match your real target system and credentials.
- `metrics` returns zero values by default and includes commented examples for where to poll real SUT telemetry.
- The current `spicebench` benchmark path uses `setup`, `metrics`, and `teardown` plus the ADBC connection returned from `setup`.

## Dependency lock

`lockfile.json` records each dependency and build plugin with its SHA-256 checksum. The build fails if a dependency is different from the lock file. After you change `pom.xml`, generate the lock file again and commit it:

```bash
mvn -f system-adapters/templates/java/pom.xml io.github.chains-project:maven-lockfile:5.19.0:generate
```
