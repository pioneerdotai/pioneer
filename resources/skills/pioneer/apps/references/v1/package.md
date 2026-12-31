# Manifest, runtime and release v1

The root `app.json` is strict JSON. Required fields are `slug` (lowercase ASCII letters and digits in hyphen-separated segments, at most 64 characters), `name`, SemVer `version`, `shortDescription`, `developer.name` and `icon.light` plus `icon.dark`. Both icon paths may name the same local artwork. Optional `composerIcon` follows the same format. Use HTTPS for listing URLs. When supplying `locales`, include a declared `defaultLocale`. Use canonical relative paths with forward slashes and no parent traversal. Check the manifest guide for accepted fields and limits.

A managed backend declares `runtime.environment`, `cwd`, `command` (an argument array), `port` and `readiness.path`. Both `ui.path` and managed `resources` depend on a runtime. Serve the UI and probe on the declared port. Keep the probe fast and signal success only when the service is usable. An installation can exist without an MCP server.

Use the Gateway's Linux target and available environments. Node, Python, native and Wasm identify runtime contracts. Gateway owns the base image. The working tree is mounted under `/app`. If `runtime.artifacts` is nonempty it must cover the target architecture. Each architecture maps to a disjoint directory and the canonical member snapshot digest including file modes. Use the release tooling for that digest. The selected payload mounts at `/payload`.

Stage only selected files under one top-level directory in a gzip-compressed TAR. Include referenced metadata, artwork, localizations, component files and the full runtime and artifact trees with executable modes intact. Exclude secrets, development bootstrap, caches and live data. Compare the archive, expanded size, largest entry, path depth, entry and component counts with `package_limits`. The transfer chunk limit applies to an individual upload request.

`managed_runtime.supported` describes platform support. `recovery` records worker recovery, and `environments` lists configured runtime images. None guarantees that virtualization, memory, disk, networking or image downloads will succeed. Discovery performs no provisioning.
