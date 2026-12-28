# Security policy

[Report a vulnerability privately](https://github.com/dzerik/ha-zvuk/security/advisories/new).
Include the integration and Home Assistant versions, impact, and steps to
reproduce with synthetic data. Remove tokens, cookies, QR codes, addresses
and signed URLs from logs. Revoke any exposed credentials.

## Automated checks

CodeQL scans source code and GitHub Actions. Dependabot checks for updates
weekly. Pull requests are checked for vulnerable dependencies.

CI audits the packages in `manifest.json` and their dependencies with the Home Assistant constraints pinned in the workflow.

See the [security workflow](.github/workflows/security.yml) for details.
