# Security policy

## Reporting a vulnerability

Report vulnerabilities privately through GitHub private vulnerability reporting: open the repository's Security tab and choose "Report a vulnerability". Do not open a public issue, pull request or discussion for a security problem.

Include the affected version or commit, a description of the impact, and the steps or a minimal request that reproduces it. You will get an acknowledgement in the advisory thread, and the fix is coordinated there before any public disclosure.

## Supported versions

Only the latest release receives security fixes.

## Scope

In scope: the broker service in this repository, including authentication, secret handling, webhook signing and verification, and the SSRF protection of outbound webhooks.

Out of scope: vulnerabilities in the vendor APIs themselves, and deployments that set `BROKER_WEBHOOK_ALLOW_PRIVATE=true` or `BROKER_WEBHOOK_ALLOW_HTTP=true`, which are meant for local tests only.
