[![Latest Version](https://img.shields.io/crates/v/rdf2hdt.svg)](https://crates.io/crates/rdf2hdt)
[![Lint](https://github.com/DeciSym/rdf2hdt/actions/workflows/format_check.yml/badge.svg)](https://github.com/DeciSym/rdf2hdt/actions/workflows/format_check.yml)
[![Build](https://github.com/DeciSym/rdf2hdt/actions/workflows/test_build.yml/badge.svg)](https://github.com/DeciSym/rdf2hdt/actions/workflows/test_build.yml)


# rdf2hdt
Command-line tool for converting RDF data to HDT

This is a Rust-based tool that converts RDF data into HDT format. It uses the `oxrdfio` crate for RDF parsing and conversion, 
and then generates and saves the data as HDT. Implementation is based on the [HDT specification](https://www.w3.org/submissions/2011/SUBM-HDT-20110330) 
and the output HDT is intended to be consumed by one of [hdt crate](https://github.com/KonradHoeffner/hdt), [hdt-cpp](https://github.com/rdfhdt/hdt-cpp),
or [hdt-java](https://github.com/rdfhdt/hdt-java).

Inputs ending in `.gz` or `.bz2` are decompressed transparently, and `.owl` files are parsed as RDF/XML.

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

## Building HDT from Rust

As of 0.4.0, `rdf2hdt` is a command-line tool only; the `build_hdt` library API has been removed.
To build HDT from Rust code, use the [hdt crate](https://crates.io/crates/hdt) directly with its `nt` feature:
`Hdt::convert_nt` or `Hdt::read_nt` for N-Triples files, and `Hdt::from_triples` for triples already in memory.

## License

This project is licensed under the BSD 3-Clause License - see the [LICENSE](LICENSE) file for details.