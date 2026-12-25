# Changelog

All notable changes to this package are documented here.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/)
and [Semantic Versioning](https://semver.org/).

## [0.1.0] - 2026-12-25

### Added

- Initial C# / .NET 10 client: in-memory buffer, background and manual
  batching to `POST /v1/batch`, bounded retry buffer, no-op when unconfigured.
- `MetricoaClient`, `MetricoaOptions` and tests covering batching, retry,
  validation and shutdown.
