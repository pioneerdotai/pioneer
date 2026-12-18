# Tool and code steps

Check `workflow_catalog` with `kind=code` first. On Intel Macs and on macOS before 26 the Gateway cannot execute code. If `code.available` is false, explain the limitation. Do not create a code step or try to run the source on the host.

Each code step uses a fresh MicroSandbox VM with 1 vCPU and 512 MiB of memory. Use the existing Pioneer Python or Node.js image. Only JSON results persist between steps. The VM is removed on success, failure or cancellation. Do not assume files, installed packages, a shell or npm persist or are available.

Supply `inputSchema` and `outputSchema`. Use standard HTTP clients for permitted network access.

Use `system:pioneer/secrets` in native API and `pioneer-system-secrets` in CLI or ACP. The planning agent looks up metadata and requests missing credentials before starting the workflow. Use `secret_urls["GITHUB_TOKEN"]` as a temporary base URL and append the approved path and query. For computed lookups list every needed name in the step's `secrets` array. Check `workflow_validate` for missing and dynamic references. Keep temporary URLs and credentials out of output and artifacts.

## Artifact example

Use `workflow_catalog` with `{"kind":"example","query":"manifest"}` for the complete graph below. Other example names are `batch`, `recheck`, `input`, `product`, `group-issues` and `github`. The GitHub sample requires the intended repository and a confirmed credential name.

A tool receives the incoming JSON object as its arguments. Read `workflow_catalog` with `kind=tools` for the current contracts. Map data to the required shape first. A script receives `input_data`. The following graph reads an authorized text artifact and creates a new one. Supply the artifact ID and version in the workflow input. For binary content decode base64 inside the VM. If a read is truncated, request the remaining offsets before processing the complete document.

```json
[
  {"type":"tool","id":"read","toolId":"artifact_read"},
  {
    "type":"code","id":"normalize","language":"node",
    "inputSchema":{"type":"object","required":["content","base64","truncated"]},
    "outputSchema":{"type":"object","properties":{"displayName":{"type":"string"},"content":{"type":"string"}},"required":["displayName","content"]},
    "source":"if (input_data.base64 || input_data.truncated) throw Error(); return {displayName: 'report.txt', content: input_data.content.trim()};"
  },
  {"type":"tool","id":"write","toolId":"artifact_create"}
]
```

Use `language: "python"` for a Python script with a final expression such as `{"displayName": "report.txt", "content": input_data["content"].strip()}`. For Node.js use `language: "node"` and return a JSON value from the async function body. Both images use the same secret URL contract. Validation parses source without running it or importing packages.
