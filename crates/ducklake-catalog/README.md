# ducklake-catalog

Pure DuckLake catalog logic for `datafusion-ducklake-provider`.

This crate contains the driver-independent parts of the implementation:
metadata models, schema reconstruction, field-id remapping, path resolution
helpers, stats logic, and shared mutation planning. It intentionally has no
DataFusion, Arrow, object-store, async runtime, or database driver dependency.

Use this crate directly when you need DuckLake format logic without tying your
code to a concrete catalog backend or DataFusion version.
