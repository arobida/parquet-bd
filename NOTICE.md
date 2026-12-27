# Origin

Derived from Blood's MIT-licensed `pkg/parquet` at:

- Repository: https://github.com/anomalyco/blood
- Release: `v0.0.25`
- Commit: `427981f4d5a53da52eaa1f70b75170bd23c2de46`
- Copyright: 2026 Anomaly; see `LICENSE`.

The local `parquet-columns` work added nullable UTF-8 and FLOAT-list column
materialization, nested schema resolution and regression tests. This standalone
package carries those changes under namespace `parquet_bd`, with Blood's
`snappy` package pinned through `package.lock`.

This is an independently maintained package, not an official Blood release.
