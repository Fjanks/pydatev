# Changelog

All notable changes to the project are documented here.

Format based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
versioning per [Semantic Versioning](https://semver.org/).

## [Unreleased]

## [0.3.1] - 2026-12-13

### Fixed

- Import works again on current Python without setuptools (`importlib.resources` instead of the removed `pkg_resources`).
- Files are read and written as Windows-1252 instead of ISO-8859-1, so the euro sign (€) works. UTF-8 files with BOM are still read.
- A failed `save()` no longer leaves a half-written CSV behind and never damages an existing file (atomic write).
- `Erzeugt am` is written in milliseconds (17 digits) as DATEV requires, instead of failing with microseconds; it is set automatically on save if empty.
- Column headings use the more common label names by default (e.g. `Konto`, `KOST1 - Kostenstelle`, `Buchungstyp`) instead of their alias label names (`Kontonummer`, `Kost 1 - Kostenstelle`, `Buchungstyp (Anzahlungen)`). 
- `Umsatz` and decimal numbers accept `int` besides `float` and `decimal.Decimal`.

### Changed

- New files default to format version 13 (current DATEV version) instead of 9.
- Lines end with CRLF, as in DATEV's own exports.
- Requires Python 3.9 or later.

## [0.3.0] - 2026-11-22

### Added

- Support decimal.Decimal besides float values for umsatz.
- New integration test
- Note for developers in README.md

### Fixed

- Loading a filename that does not include a preceding path (like 'EXTF_buchungsstapel.csv' without './' at the beginning) works as expected now. 

### Changed

- Code formatting using ruff.

## [0.2.0]

### Added

- Support for reading and writing documents (Belege) that accompany the datev csv file in the form of a zip archive. 

### Fixed 
- Allow quotation marks in text fields. For example, the field `Beleglink` may contain
  `BEDI "<UUID>"`.

### Changed
- Show a more user-friendly error message when the parsing fails. 
