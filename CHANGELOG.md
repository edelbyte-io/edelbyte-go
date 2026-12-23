# Changelog

All notable changes to the Edelbyte Go SDK are documented here.

Format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

---

## [0.20.0] - 2026-12-23

Initial public release. All Edelbyte SDKs share one version number, so the first public version is 0.20.0.

Go module `go.edelbyte.io/sdk`:

- KQL queries and management commands, with streaming results.
- Stream and file ingest with ingestion status tracking.
- Token providers for OIDC, AWS IAM, Azure managed identity and OrgService service accounts, plus protected-resource discovery.
- A program links only the packages it imports.
