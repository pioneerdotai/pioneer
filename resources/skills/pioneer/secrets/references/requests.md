# Requesting an API credential

For a GitHub issue report, first call `secrets_list` with `{"origin":"https://api.github.com","account":"acme"}`. Review the returned scope, environment and description. When several credentials match, let the user choose a name.

If the credential is missing, send the following metadata to `secrets_request`. Replace the repository and account with the intended target.

```json
{
  "secrets": [
    {
      "name": "GITHUB_TOKEN",
      "question": "Which GitHub token should I use?",
      "description": "Read open issues in acme/app for the weekly report",
      "origin": "https://api.github.com",
      "account": "acme",
      "method": "GET",
      "path": "/repos/acme/app/issues",
      "header": "Authorization"
    }
  ]
}
```

The user enters the token privately. Inspect each entry in the response. For `already_exists` and `matching_secrets_found`, check the returned scope before selecting an existing name. A stored entry without an origin cannot authenticate an HTTP call. If the form closes without a confirmed name, leave that dependency unresolved.

Use `urlopen(secret_urls["GITHUB_TOKEN"] + "/repos/acme/app/issues")` after importing `urlopen` from `urllib.request` in Python. In Node.js use `await fetch(secret_urls.GITHUB_TOKEN + "/repos/acme/app/issues")`. The Gateway supplies the credential to the approved HTTPS recipient. Use query parameters for pagination.
