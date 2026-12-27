# Changelog

All notable changes to this package are documented here.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/)
and [Semantic Versioning](https://semver.org/).

## [0.1.1] - 2026-12-27

### Added

- `AddMetricoa(IConfiguration)` host integration: configuration section and
  `METRICOA_*` environment fallback, singleton registration, logging hook and
  host disposal.
- `IMetricoaClient` interface for dependency injection and test doubles.
- Synchronous non-throwing `Track(...)` method; `TrackAsync(...)` remains as a
  compatibility wrapper.
- `Service`, `Environment`, `DefaultChannel` and `DefaultTags` options, merged
  into every event.
- `Enabled` option to disable tracking independently of URL/key.

### Changed

- Invalid event names and tracking after disposal are reported through
  `OnError` instead of throwing.
- Added Microsoft.Extensions configuration/dependency-injection/logging
  abstractions for host integration.

## [0.1.0] - 2026-12-25

### Added

- Initial C# / .NET 10 client: in-memory buffer, background and manual
  batching to `POST /v1/batch`, bounded retry buffer, no-op when unconfigured.
- `MetricoaClient`, `MetricoaOptions` and tests covering batching, retry,
  validation and shutdown.
