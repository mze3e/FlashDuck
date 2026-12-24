# Changelog

All notable changes are listed here. The project follows [semantic versioning](https://semver.org/).

## Unreleased

## 1.1.0

The first release on PyPI.

### Added
- `Store.open(cache=True)` answers reads from memory (`pip install "flashduck[cache]"`).

## 1.0.0

A rebuild on DuckLake. Not published to PyPI.

### Changed
- Tables are DuckLake tables with keys, unique values, row versions, transactions and history.
- Every save is copied to S3 or a folder, with checksummed restores and a single-writer lock.

### Removed
- `FlashDuckEngine`, the folder monitor and the old sync classes of 0.1. Load old files with `flashduck import`.
