# cimdea

Cimdea is a Rust Crate for working with IPUMS-like microdata for aggregation, extraction and processing.

The library supports high-level  tabulation interfaces to IPUMS-like data and data processing and extraction.  See the [docs](https://ccdavis.github.io/cimdea/cimdea/index.html).

The `abacus` binary creates cross-tabs from the command line, taking care of some complexities like joining multiple record types and allowing for bucketing continuous value variables, and applying record weights if available.

## Building

Cimdea uses the [`duckdb`](https://crates.io/crates/duckdb) crate with the `bundled` feature, so DuckDB is compiled from C++ source during the build. The crate encodes the DuckDB version in its minor version number (`duckdb = "1.20001.0"` is DuckDB 2.0.1). It requires Rust 1.88 or newer.

Compiling DuckDB from source is slow and uses a lot of RAM. On a machine with limited RAM, build in release mode with `-j 1` and link with `lld`:

```sh
RUSTFLAGS="-C link-arg=-fuse-ld=lld" cargo build --release -j 1
RUSTFLAGS="-C link-arg=-fuse-ld=lld" cargo test --release -j 1
```

A clean build takes about half an hour, mostly in `libduckdb-sys`. Keep `RUSTFLAGS` the same across `cargo build`, `cargo test`, and `cargo run`, or Cargo will recompile DuckDB.

Keep the `parquet` crate (used to read Parquet metadata directly) on the same Arrow major version that `duckdb` depends on so Cargo only compiles one copy of Arrow.

### DuckDB build features and runtime extensions

DuckDB can fetch code over the network in two different ways: during the Cargo build, or at runtime when loading extensions.

#### Build time (`download-lib`)

`libduckdb-sys` ships the DuckDB C++ source (`duckdb.tar.gz`), so the `bundled` build does not download anything. However, the `duckdb` crate enables `libduckdb-sys/download-lib` by default, which pulls in `ureq` (with `rustls` and `ring`) as a build dependency to download a prebuilt `libduckdb` shared library. With `bundled` enabled that download code isn't used, so `Cargo.toml` disables default features:

```toml
duckdb = { version = "1.20001.0", default-features = false, features = ["bundled","parquet"]}
```

Keep `default-features = false` when upgrading `duckdb`. If `ureq` shows up in `Cargo.lock` again, run `cargo tree -e features -i libduckdb-sys` to see what brought `download-lib` back.

#### Runtime (extension autoinstall and autoload)

Regardless of Cargo features, bundled DuckDB compiles with `DUCKDB_EXTENSION_AUTOINSTALL_DEFAULT=1` and `DUCKDB_EXTENSION_AUTOLOAD_DEFAULT=1`. Only `parquet` and `core_functions` are compiled into cimdea. By default, if a query needs another extension (for example, `httpfs` for an `https://` or `s3://` path, or `json` for JSON functions), DuckDB downloads it from `http://extensions.duckdb.org` into `~/.duckdb/extensions/` and loads it.

That default works fine for interactive use, but it causes trouble on shared servers or multi-user installs of `abacus`:

* Queries that need an unbundled extension require outbound network access, so they will fail on offline machines.
* Extensions are cached under `~/.duckdb/extensions/` for whichever user runs the process. Service accounts may not have a writable home directory, and different users get separate caches.
* Dynamic extensions load native code into the process at runtime. DuckDB checks signatures by default (`allow_unsigned_extensions = false`, which shouldn't be disabled in deployed binaries), but community extensions are still third-party code.

To avoid this, open DuckDB connections with `cimdea::tabulate::duckdb_connection()` instead of `Connection::open_in_memory()`. It sets:

| Setting | Value | Effect |
|---|---|---|
| `autoinstall_known_extensions` | `false` | Disables automatic extension downloads |
| `autoload_known_extensions` | `false` | Disables loading extensions from `~/.duckdb` |
| `allow_community_extensions` | `false` | Disables third-party community extensions |
| `lock_configuration` | `true` | Prevents SQL `SET` statements from changing these settings |

Compiled-in extensions (`parquet`, `core_functions`) are registered at startup, so reading Parquet files still works as usual. Any query that needs another extension fails immediately with an error (for example, `"... requires the json extension ..."`) instead of trying to download it.

If you need another extension, compile it in rather than relaxing these settings. `json` and `bundled-icu` are available as `duckdb` Cargo features alongside `bundled`; other extensions require `bundled-cmake`.

Note that these settings do not block explicit `INSTALL` or `LOAD` SQL statements (cimdea never generates them). Blocking explicit `LOAD` requires `enable_external_access = false`, which also prevents reading local files unless `allowed_directories` is set to the data root.

## CIMDEA = Convenient IPUMS-like Microdata Extraction and Aggregation

The main idea here is not to make a general data processing tool but instead take advantage of all the conventions in IPUMS datasets. These are demographic data at the individual level from surveys or censuses. By assuming IPUMS conventions and a bit of (optional) configuration we can provide a powerful, high-level, easy to use set of features.

Metadata in varying amounts accompanies IPUMS datasets. A minimal metadata level ought to provide enough information to power most features in this library. With more metadata (from the IPUMS API or internal databases), the library should produce the same data outputs but more richly documented.

The tabulation interface takes a variables list, datasets list and some filtering criteria. The data extraction interface should take a similar input but deliver records rather than summaries. The processing interface should provide a hierarchical representation of individual level data in a way that's easy to work with programmatically.

Possible uses: 
* Create a high-speed tabulation tool on the command line or an API to serve up tabulations to a front-end user facing application.
* Build a fast, low-resource extract engine and server for user driven or automated IPUMS data testing 
* Use the processing interface to make a rich, responsive data browser and search tool.


### Goals

* Explore modern data engineering libraries. The primary tool will be DuckDB but Polars may prove useful as well. Data Fusion might end up in the mix. Currently I have working code with DuckDB for aggregation.
* Support "low metadata" environments (nothing but file names and any built-in schema on the data files) or normal metadata environments with extra variable and dataset level metadata including integrated variable category metadata. Identify which library features can run in which environment and expose these feature flags at run-time.
* Support the legacy fixed-width format. I have some working, performant code to do this. Primarily this support will be to allow conversion to Parquet or importing to DuckDB.
* Support CSV.
* Multithreading support: In many cases processing IPUMS data is embarrassingly parallel, so some effort should be given to threading in the library design. If it's hard, don't bother. Data Fusion is designed ground-up with concurrency in mind and Polars and DuckDB take advantage of multiple cores in places.

Experimenting with data libraries: DuckDB can interoperate with Polars: You can make a Polars data frame from an Arrow data frame returned by a DuckDB query, and you can query a Polars data frame with DuckDB SQL. Also, Polars has a (maybe nascent) SQL module. Data Fusion has good SQL support and a data frame interface as well. So there are going to be quite a few combinations to try, balancing performance and flexibility.

### IPUMS Conventions assumed by Cimdea

You can count on a few things:

* A "dataset" will have one or more record sets; if more than one then there is a hierarchical relationship between all records and linking keys in a typical primary / foreign key arrangement. For instance, census data usually has household records and person records; each person belongs to one household, and every household has zero or more people.
* A common set of column ("variable") names: IPUMS data "integrates" data across time to make the most comparable data collection possible. So while not all information is available in every dataset in a collection, if it is, then names of the columns will match and values will retain the same meaning across datasets.
* Record types and the relationships between them are the same for all datasets in a collection.
* If there are weight variables, they are the same across a collection.
* Data has one of three types: integer, string or floating point. Most data is 64-bit integer; with modern compression and column oriented storage compression for variables with small ranges, this is just as good as using a mixture of integer sizes. Strings are UTF-8 in IPUMS column storage (parquet) but are Latin-1 in the legacy fixed-width format. In code they should always be UTF-8.
* There are conventional directory arrangements for data and metadata. Users outside IPUMS won't need to use the default but adopting some convention is quite useful. This is configurable.
* Datasets within a collection have conventional names: DATASET_COLLECTION.RecordType.Format. For instance the U.S. Census IPUMS data for 1950 files would be `us1950a_usa.H.parquet` and `us1950a_usa.P.parquet`.
* If metadata is available (it may not be), then we can count on some variables being "categorical" with a defined set of values and labels for those values. We can also count on the variables being split into "source" and "integrated" types; "source" variables provide the raw materials for the integrated variables. For most functionality this detail isn't needed but can be very useful for documentation and auditing purposes.
