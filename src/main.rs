// Copyright (c) 2025, Decisym, LLC
// Licensed under the BSD 3-Clause License (see LICENSE file in the project root).

//! # rdf2hdt Converter
//!
//! This is a Rust-based tool that converts RDF data into HDT format. It uses the `oxrdfio` crate
//! for RDF parsing and conversion, and then generates and saves the data as HDT.
//! Implementation is based on the [HDT specification](https://www.w3.org/submissions/2011/SUBM-HDT-20110330)
//! and the output HDT is intended to be consumed by one of [hdt crate](https://github.com/KonradHoeffner/hdt),
//! [hdt-cpp](https://github.com/rdfhdt/hdt-cpp), or [hdt-java](https://github.com/rdfhdt/hdt-java).
//!
//! ## Features
//! - Parses RDF input and converts it to RDF triples
//! - Convert NTriple data into HDT format
//! - Transparent gzip (`.gz`) and bzip2 (`.bz2`) decompression of input files
//! - `.owl` files parsed as RDF/XML
//!
//! ## Usage
//! Run the rdf2hdt converter from the command line. For detailed usage information, run:
//! ```
//! rdf2hdt --help
//! ```
//!
//! ## Example
//! To convert a RDF file to HDT format and write to the specified output file:
//! ```
//! rdf2hdt convert --input data.ttl --output result.hdt
//! ```
//! This will take `data.ttl`, convert to NTriple, and generate and save the HDT output to `result.hdt`.

mod builder;
mod rdf_reader;

use builder::build_hdt;
use clap::{CommandFactory, Parser, Subcommand};
use std::process::ExitCode;

/// Command-line interface for rdf2hdt Converter
///
/// This struct defines the command-line interface (CLI) for interacting with the rdf2hdt converter.
#[derive(Parser)]
#[command(version, about = "Converts RDF data into HDT format.")]
struct Cli {
    /// CLI command selection
    #[command(subcommand)]
    command: Option<Commands>,
    #[command(flatten)]
    verbose: clap_verbosity_flag::Verbosity,
}

/// Supported Commands
///
/// Contains the available commands for the rdf2hdt converter.
// These doc comments double as clap's `--help` text, so URLs stay bare there.
#[allow(rustdoc::bare_urls)]
#[derive(Subcommand)]
enum Commands {
    /// Convert RDF to HDT.
    ///
    /// The `convert` command parses RDF files, converts it to RDF triples using `oxrdfio` for parsing
    /// and conversion, and then generates and saves the data as HDT.
    Convert {
        /// Path to input RDF file(s).
        ///
        /// Provide the path to one or more RDF files that will be parsed and converted.
        /// RDF syntaxes supported: see https://crates.io/crates/oxrdfio.
        /// `.owl` files are parsed as RDF/XML. Inputs ending in `.gz` or `.bz2`
        /// are transparently decompressed.
        #[arg(short, long, num_args = 1..)]
        input: Vec<String>,

        /// Path to output file.
        ///
        /// Specify the path to save the generated HDT.
        #[arg(short, long)]
        output: String,
    },
}

fn main() -> ExitCode {
    let cli = Cli::parse();

    env_logger::Builder::new()
        .filter_level(cli.verbose.log_level_filter())
        .init();

    match &cli.command {
        Some(Commands::Convert { input, output }) => match build_hdt(input, output) {
            Ok(_) => ExitCode::SUCCESS,
            Err(e) => {
                eprintln!("Error: {e}");
                ExitCode::FAILURE
            }
        },
        None => {
            let _ = Cli::command().print_help();
            eprintln!();
            ExitCode::FAILURE
        }
    }
}
