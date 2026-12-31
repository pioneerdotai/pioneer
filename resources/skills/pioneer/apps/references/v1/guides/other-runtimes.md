# Native and WebAssembly backends

<span id="serve-a-python-app" />

Use the [Python lesson](https://docs.getpioneer.dev/develop-apps/first-app-python) for a full Todo backend. This smaller exercise focuses on the managed runtime contract. The same Rust code serves `/healthz` and an HTML page on Linux or through Wasmtime.

## Start the project

Run `cargo new hello-pioneer --bin` and change into the new directory. Add these entries under `[dependencies]` in `Cargo.toml`.

```toml Cargo.toml
serde_json = "1.0"
subtle = "2.6"
```

Replace the generated greeting in `src/main.rs` with these imports and the bootstrap reader. The environment variable points to the file mounted by Gateway. Read the proxy credential before starting the listener.

```rust src/main.rs
use std::{
    env, fs,
    io::{self, BufRead, BufReader, Read, Write},
    net::{TcpListener, TcpStream},
    time::Duration,
};
use subtle::ConstantTimeEq;

fn execution_key() -> Result<String, Box<dyn std::error::Error>> {
    let path = env::var("PIONEER_BOOTSTRAP")?;
    let mut buffer = Vec::new();
    fs::File::open(path)?.take(16385).read_to_end(&mut buffer)?;
    if buffer.len() > 16384 {
        return Err("Bootstrap too large".into());
    }
    let value: serde_json::Value = serde_json::from_slice(&buffer)?;
    let key = value["ui_proxy"]["credential"].as_str().ok_or("Missing credential")?;
    if key.len() != 64 || !key.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')) {
        return Err("Invalid execution credential".into());
    }
    Ok(key.to_owned())
}
```

## Read and authenticate one request

Append the request reader. It limits each line to 4096 bytes and checks that there is exactly one matching credential. This example serves short HTTP/1 requests and closes the socket after each response.

```rust src/main.rs
fn read_line(reader: &mut impl BufRead, line: &mut String) -> io::Result<()> {
    line.clear();
    reader.take(4097).read_line(line)?;
    if line.len() > 4096 || !line.ends_with("\r\n") {
        return Err(io::Error::other("Incomplete or oversized HTTP line"));
    }
    Ok(())
}

fn read_request(stream: &TcpStream, key: &str) -> io::Result<(String, bool)> {
    let mut reader = BufReader::new(stream);
    let mut line = String::new();
    read_line(&mut reader, &mut line)?;
    let request = line.trim_end().to_owned();
    let mut count = 0;
    let mut matched = false;
    for _ in 0..64 {
        read_line(&mut reader, &mut line)?;
        if line == "\r\n" {
            return Ok((request, count == 1 && matched));
        }
        let (name, value) = line.split_once(':').ok_or(io::Error::other("Invalid header"))?;
        if name.eq_ignore_ascii_case("pioneer-app-execution-credential") {
            count += 1;
            matched = bool::from(value.trim().as_bytes().ct_eq(key.as_bytes()));
        }
    }
    Err(io::Error::other("Too many headers"))
}
```

## Reply and listen

Append the response writer and entry point. The listener must accept connections on the manifest's port inside the sandbox. The override lets you use a loopback port with a fixture bootstrap on a development machine.

```rust src/main.rs
fn serve(mut stream: TcpStream, key: &str) -> io::Result<()> {
    stream.set_read_timeout(Some(Duration::from_secs(2)))?;
    stream.set_write_timeout(Some(Duration::from_secs(2)))?;
    let (request, allowed) = read_request(&stream, key)?;
    let mut parts = request.split_ascii_whitespace();
    let method = parts.next();
    let path = parts.next();
    let (status, page) = match (allowed, method, path) {
        (false, _, _) => ("401 Unauthorized", ""),
        (true, Some("GET"), Some("/healthz")) => ("204 No Content", ""),
        (true, Some("GET"), Some("/")) => ("200 OK", "<!doctype html><h1>Hello from a managed backend</h1>"),
        _ => ("404 Not Found", ""),
    };
    write!(stream, "HTTP/1.1 {status}\r\nConnection: close\r\nCache-Control: no-store\r\n")?;
    if status != "204 No Content" {
        write!(stream, "Content-Type: text/html; charset=utf-8\r\nContent-Length: {}\r\n", page.len())?;
    }
    write!(stream, "\r\n{page}")
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let key = execution_key()?;
    let address = env::var("HELLO_PIONEER_LISTEN").unwrap_or_else(|_| "0.0.0.0:3000".into());
    let listener = TcpListener::bind(address)?;
    for stream in listener.incoming() {
        let _ = serve(stream?, &key);
    }
    Ok(())
}
```

From the `hello-pioneer` root, use Python 3 to create the icon required by the manifest.

```bash
mkdir -p assets
python3 -c 'import base64,pathlib; pathlib.Path("assets/icon.png").write_bytes(base64.b64decode("iVBORw0KGgoAAAANSUhEUgAAACAAAAAgCAIAAAD8GO2jAAAAO0lEQVR4nGNwtjhFU8QwasGoBXSz4MvX/2ho1IJRC/BbgGkcMWjUglEL6JpMRy0YkRaQjUYtGLWAcgQAz30695B8FOEAAAAASUVORK5CYII="))'
```

Create the metadata from [Describe the app](https://docs.getpioneer.dev/develop-apps/first-app#describe-the-app) with slug `hello-pioneer`, name `Hello Pioneer`, and description `Open a view from a managed backend.` Add these fields inside the outer object, with a comma after the categories array.

```json app.json
  "runtime": {
    "environment": "native",
    "cwd": "runtime",
    "command": ["/app/runtime/hello-pioneer"],
    "port": 3000,
    "readiness": { "path": "/healthz" }
  },
  "ui": { "path": "/" }
```

<span id="ship-a-native-backend" />

<span id="build-for-a-linux-guest" />

## Build a native Linux executable

On an x86-64 Linux host with `musl-gcc` installed, run the following. On Debian or Ubuntu the linker is in `musl-tools`.

```bash
rustup target add x86_64-unknown-linux-musl
CARGO_TARGET_X86_64_UNKNOWN_LINUX_MUSL_LINKER=musl-gcc cargo build --release --target x86_64-unknown-linux-musl
mkdir -p runtime
install -m 755 target/x86_64-unknown-linux-musl/release/hello-pioneer runtime/hello-pioneer
```

This build targets Linux on x86-64. Build for `aarch64-unknown-linux-musl` with the matching linker on ARM64. For automatic selection, use [architecture-specific payloads](https://docs.getpioneer.dev/develop-apps/packaging#package-architecture-specific-files).

<span id="ship-a-wasm-backend" />

## Build for Wasmtime

To package the module instead of the native executable, run these commands.

```bash
rustup target add wasm32-wasip2
cargo build --release --target wasm32-wasip2
mkdir -p runtime
cp target/wasm32-wasip2/release/hello-pioneer.wasm runtime/
```

Set `runtime.environment` to `wasm` and replace `runtime.command` with the array below. Wasmtime's WASI socket support lets the module listen on the sandbox network. Preopening the directory lets the module read the mounted bootstrap.

```json
[
  "wasmtime", "run", "-S", "inherit-network=y",
  "--dir", "/pioneer", "--env", "PIONEER_BOOTSTRAP",
  "/app/runtime/hello-pioneer.wasm"
]
```

## Stage and open the view

From the project directory, set `binary` on the first line to `hello-pioneer` for the native manifest or `hello-pioneer.wasm` for the Wasm manifest. Copy the selected runtime file into the stage.

```bash
binary=hello-pioneer
stage=$(mktemp -d)
mkdir -p "$stage/hello-pioneer/runtime" dist
cp app.json "$stage/hello-pioneer/"
cp -R assets "$stage/hello-pioneer/"
cp "runtime/$binary" "$stage/hello-pioneer/runtime/"
COPYFILE_DISABLE=1 tar -czf "dist/$binary-0.1.0.tar.gz" -C "$stage" hello-pioneer
tar -tzf "dist/$binary-0.1.0.tar.gz"
```

[Install the archive](https://docs.getpioneer.dev/apps/installing) in a test workspace with a managed runtime and select **Hello Pioneer** in **Apps**. Click **Open App** in its details panel. The expected heading is **Hello from a managed backend**. Gateway checks that `/healthz` succeeds with the execution credential and denies a request without it. For the transport and filesystem details, see [App runtime](https://docs.getpioneer.dev/architecture/apps/runtime#guest-environment).
