[![Latest Version](https://img.shields.io/crates/v/rdf2hdt.svg)](https://crates.io/crates/rdf2hdt)
[![Lint](https://github.com/DeciSym/rdf2hdt/actions/workflows/format_check.yml/badge.svg)](https://github.com/DeciSym/rdf2hdt/actions/workflows/format_check.yml)
[![Build](https://github.com/DeciSym/rdf2hdt/actions/workflows/test_build.yml/badge.svg)](https://github.com/DeciSym/rdf2hdt/actions/workflows/test_build.yml)


# rdf2hdt
Command-line tool for converting RDF data to HDT

> **Planned deprecation:** the command-line tool that ships with the [hdt crate](https://crates.io/crates/hdt) converts only N-Triples to HDT.
> rdf2hdt exists to convert the other RDF syntaxes, and will be deprecated once the hdt tool supports them.
> See [rdf2hdt and the hdt CLI](#rdf2hdt-and-the-hdt-cli) for how the two differ.

This is a Rust-based tool that converts RDF data into HDT format. It reads N-Triples, N-Quads, Turtle, TriG, N3, RDF/XML and JSON-LD,
parsed with the [`oxrdfio`](https://crates.io/crates/oxrdfio) crate, and merges any number of input files, in any mix of these syntaxes,
into one HDT file. Implementation is based on the [HDT specification](https://www.w3.org/submissions/2011/SUBM-HDT-20110330)
and the output HDT is intended to be consumed by one of [hdt crate](https://github.com/KonradHoeffner/hdt), [hdt-cpp](https://github.com/rdfhdt/hdt-cpp),
or [hdt-java](https://github.com/rdfhdt/hdt-java).

## Installation

Install `rdf2hdt` with `cargo`:

```bash
cargo install rdf2hdt
```

## Usage

The `rdf2hdt` CLI tool is used for generating HDT files from RDF input data.

```bash
$ rdf2hdt convert --help
Convert RDF to HDT.

The `convert` command parses RDF files, converts it to RDF triples using `oxrdfio` for parsing and conversion, and then generates and saves the data as HDT.

Usage: rdf2hdt convert [OPTIONS] --output <OUTPUT>

Options:
  -i, --input <INPUT>...
          Path to input RDF file(s).

          Provide the path to one or more RDF files that will be parsed and converted. RDF syntaxes supported: see https://crates.io/crates/oxrdfio. `.owl` files are parsed as RDF/XML. Inputs ending in `.gz` or `.bz2` are transparently decompressed.

  -o, --output <OUTPUT>
          Path to output file.

          Specify the path to save the generated HDT.

  -v, --verbose...
          Increase logging verbosity

  -q, --quiet...
          Decrease logging verbosity

  -h, --help
          Print help (see a summary with '-h')
```

### Input formats

`rdf2hdt` picks each input's syntax from its file extension:

| Syntax | Extensions |
|---|---|
| N-Triples | `.nt` |
| N-Quads | `.nq` |
| Turtle | `.ttl` |
| TriG | `.trig` |
| N3 | `.n3` |
| RDF/XML | `.rdf`, `.xml`, `.owl` |
| JSON-LD | `.jsonld`, `.json` |

- Any input can also be compressed with gzip or bzip2: add `.gz` or `.bz2` after the syntax's extension, as in `data.ttl.gz`.
- HDT stores triples only, so the named graphs in N-Quads and TriG input are merged into one graph, with a warning.
- JSON-LD input must define its `@context` inline: remote contexts aren't fetched.
- When every input is N-Triples, the files skip `oxrdfio` and go straight to hdt's faster, parallel N-Triples converter, `Hdt::convert_nt`.

## rdf2hdt and the hdt CLI

The [hdt crate](https://crates.io/crates/hdt) ships its own command-line tool, `hdt`, installed with `cargo install hdt --features cli`.
Both tools build HDT with the hdt library, and for N-Triples input they run the same conversion, `Hdt::convert_nt`.
They differ in the input they accept:

| | `rdf2hdt convert` | `hdt convert` |
|---|---|---|
| RDF input syntaxes | N-Triples, N-Quads, Turtle, TriG, N3, RDF/XML, JSON-LD | N-Triples |
| Compressed input (`.gz`, `.bz2`) | Yes | No |
| Input files per run | Any number, merged into one HDT | One |
| Output | HDT | HDT, N-Triples or Turtle |

The hdt tool also reads HDT files: it can convert HDT back to N-Triples or Turtle, and `hdt info` summarizes a file.
rdf2hdt only writes HDT.

rdf2hdt's HDT-building code has already moved into the hdt crate: HDT writing in [hdt#60](https://github.com/KonradHoeffner/hdt/pull/60)
and N-Triples conversion in [hdt#71](https://github.com/KonradHoeffner/hdt/pull/71). What remains here is the front end: parsing the
other RDF syntaxes, decompressing input and merging files. **Once the hdt tool can read these other RDF syntaxes, rdf2hdt will be
deprecated in favor of it.**

## Building HDT from Rust

As of 0.4.0, `rdf2hdt` is a command-line tool only; the `build_hdt` library API has been removed.
To build HDT from Rust code, use the [hdt crate](https://crates.io/crates/hdt) directly with its `nt` feature:
`Hdt::convert_nt` or `Hdt::read_nt` for N-Triples files, and `Hdt::from_triples` for triples already in memory.

## License

This project is licensed under the BSD 3-Clause License - see the [LICENSE](LICENSE) file for details.