// Copyright (c) 2025, Decisym, LLC
// Licensed under the BSD 3-Clause License (see LICENSE file in the project root).

use crate::rdf_reader::{concat_nt, convert_to_hdt};
use log::{debug, error};
use std::{
    fmt,
    fs::File,
    io::{self, BufWriter, Write},
    path::{Path, PathBuf},
};

#[derive(Debug)]
pub enum Error {
    Io(io::Error),
    Hdt(hdt::hdt::Error),
    Parse(Box<dyn std::error::Error + Send + Sync>),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Io(e) => write!(f, "I/O error: {e}"),
            Error::Hdt(e) => write!(f, "HDT error: {e}"),
            Error::Parse(e) => write!(f, "parse error: {e}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Io(e) => Some(e),
            Error::Hdt(e) => Some(e),
            Error::Parse(e) => Some(e.as_ref()),
        }
    }
}

impl From<io::Error> for Error {
    fn from(e: io::Error) -> Self {
        Error::Io(e)
    }
}

impl From<hdt::hdt::Error> for Error {
    fn from(e: hdt::hdt::Error) -> Self {
        Error::Hdt(e)
    }
}

/// Convert `inputs` into a single HDT file at `dest`.
///
/// When every input is N-Triples, `hdt` parses them in parallel and writes the
/// HDT directly with [`hdt::Hdt::convert_nt`], never building the query indexes
/// that only a loaded, queryable `Hdt` needs. Any other RDF syntax is parsed
/// with oxrdfio and streamed into the dictionary via `Hdt::from_triples`.
/// `dest` is created (or truncated) only once there is output to write, so a
/// conversion that fails leaves an existing file untouched.
pub fn build_hdt<P: AsRef<Path>, Q: AsRef<Path>>(inputs: &[P], dest: Q) -> Result<(), Error> {
    if inputs.is_empty() {
        error!("no files provided");
        return Err(
            io::Error::new(io::ErrorKind::InvalidInput, "no files provided to convert").into(),
        );
    }

    let timer = std::time::Instant::now();
    let all_nt = inputs.iter().all(|p| {
        p.as_ref()
            .extension()
            .and_then(|e| e.to_str())
            .is_some_and(|e| e.eq_ignore_ascii_case("nt"))
    });
    let mut out = CreateOnWrite {
        path: dest.as_ref(),
        file: None,
    };

    // N-Triples inputs go straight to `hdt`'s parallel N-Triples converter: a
    // single file as-is, multiple files concatenated into one temp file. Any
    // other RDF syntax is parsed with oxrdfio and streamed directly into the HDT
    // dictionary via `Hdt::from_triples`, skipping a serialize-to-NT-and-reparse
    // round trip through a temp file.
    if all_nt {
        let (nt_path, _tmp_guard): (PathBuf, Option<tempfile::NamedTempFile>) = if inputs.len() == 1
        {
            (inputs[0].as_ref().to_path_buf(), None)
        } else {
            let tmp = tempfile::Builder::new().suffix(".nt").tempfile()?;
            concat_nt(inputs, tmp.reopen()?)?;
            (tmp.path().to_path_buf(), Some(tmp))
        };
        // `hdt` reports malformed N-Triples as an `InvalidData` I/O error:
        // surface that as a parse error, as for every other input syntax.
        hdt::Hdt::convert_nt(&nt_path, &mut out).map_err(|e| match e {
            hdt::hdt::Error::Io(e) if e.kind() == io::ErrorKind::InvalidData => {
                Error::Parse(Box::new(e))
            }
            hdt::hdt::Error::Io(e) => Error::Io(e),
            e => Error::Hdt(e),
        })?;
    } else {
        let converted_hdt = convert_to_hdt(inputs)?;
        debug!("HDT build time: {:?}", timer.elapsed());
        converted_hdt.write(&mut out)?;
    }
    // `hdt` flushes after writing, but don't rely on it: dropping the buffer
    // would silently swallow a final write error.
    out.flush()?;

    debug!("Total execution time: {:?}", timer.elapsed());
    Ok(())
}

/// Writes to `path`, creating (or truncating) it on the first write, so a
/// conversion that fails before producing any output leaves an existing file
/// as it was. `hdt`'s own CLI guards `convert_nt` the same way.
struct CreateOnWrite<'a> {
    path: &'a Path,
    file: Option<BufWriter<File>>,
}

impl Write for CreateOnWrite<'_> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let file = match &mut self.file {
            Some(file) => file,
            None => self
                .file
                .insert(BufWriter::with_capacity(1 << 20, File::create(self.path)?)),
        };
        file.write(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.file.as_mut().map_or(Ok(()), Write::flush)
    }
}

#[cfg(test)]
mod tests {

    use super::*;
    use walkdir::WalkDir;

    fn run_sparql_suite(suite: &str) -> Result<(), Error> {
        let suite_dir = format!("tests/resources/rdf-tests/sparql/{suite}");
        assert!(
            std::path::Path::new(&suite_dir).exists(),
            "{suite_dir} not found — run `git submodule update --init` to fetch rdf-tests"
        );

        let input_files = find_ttl_files(&suite_dir);
        assert!(
            !input_files.is_empty(),
            "no .ttl files found under {suite_dir}"
        );

        let tmp = tempfile::tempdir()?;
        let mut failures = Vec::new();

        for f in &input_files {
            let p = std::path::Path::new(f);
            let parent_name = p
                .parent()
                .and_then(|x| x.file_name())
                .and_then(|x| x.to_str());
            let file_name = p.file_name().and_then(|n| n.to_str());

            if file_name == Some("manifest.ttl") || parent_name == Some(suite) {
                continue;
            }

            let stem = p.file_stem().and_then(|s| s.to_str()).unwrap_or("out");
            let out = tmp
                .path()
                .join(format!("{}_{}.hdt", parent_name.unwrap_or("root"), stem));

            if let Err(e) = build_hdt(std::slice::from_ref(f), &out) {
                failures.push(format!("{f}: build: {e}"));
                continue;
            }

            let reader = match std::fs::File::open(&out) {
                Ok(file) => std::io::BufReader::new(file),
                Err(e) => {
                    failures.push(format!("{f}: open: {e}"));
                    continue;
                }
            };
            if let Err(e) = hdt::Hdt::read(reader) {
                failures.push(format!("{f}: read: {e}"));
            }
        }

        assert!(
            failures.is_empty(),
            "{} conversion failure(s) in {suite}:\n{}",
            failures.len(),
            failures.join("\n")
        );
        Ok(())
    }

    #[test]
    fn sparql10_tests() -> Result<(), Error> {
        run_sparql_suite("sparql10")
    }

    #[test]
    fn sparql11_tests() -> Result<(), Error> {
        run_sparql_suite("sparql11")
    }

    #[test]
    fn sparql12_tests() -> Result<(), Error> {
        run_sparql_suite("sparql12")
    }

    #[test]
    fn multi_nt_concat() -> Result<(), Error> {
        let tmp = tempfile::tempdir()?;
        let a = tmp.path().join("a.nt");
        let b = tmp.path().join("b.nt");
        // `a` intentionally omits a trailing newline to exercise the separator.
        std::fs::write(&a, "<http://ex/a> <http://ex/p> <http://ex/o1> .")?;
        std::fs::write(&b, "<http://ex/b> <http://ex/p> <http://ex/o2> .\n")?;

        let out = tmp.path().join("merged.hdt");
        build_hdt(&[&a, &b], &out)?;

        let reader = std::io::BufReader::new(std::fs::File::open(&out)?);
        assert_eq!(hdt::Hdt::read(reader)?.triples_all().count(), 2);
        Ok(())
    }

    /// Malformed N-Triples on the all-`.nt` path (handled by `hdt`'s converter)
    /// must be reported as a parse error, like any other syntax, and not panic;
    /// the destination must be neither created nor, if it exists, truncated.
    #[test]
    fn malformed_nt_is_a_parse_error() -> Result<(), Error> {
        let tmp = tempfile::tempdir()?;
        let bad = tmp.path().join("bad.nt");
        // Subject and predicate but no object before the `.`.
        std::fs::write(&bad, "<http://ex/s> <http://ex/p> .\n")?;
        let out = tmp.path().join("bad.hdt");
        let err = build_hdt(&[&bad], &out).expect_err("expected a parse error");
        assert!(matches!(err, Error::Parse(_)), "got {err:?}");
        assert!(!out.exists(), "no output should be written on failure");

        std::fs::write(&out, "previous output")?;
        build_hdt(&[&bad], &out).expect_err("expected a parse error");
        assert_eq!(std::fs::read_to_string(&out)?, "previous output");
        Ok(())
    }

    fn find_ttl_files<P: AsRef<std::path::Path>>(dir: P) -> Vec<String> {
        WalkDir::new(dir)
            .into_iter()
            .filter_map(|e| e.ok())
            .filter(|e| e.path().extension().is_some_and(|ext| ext == "ttl"))
            .map(|e| e.path().display().to_string())
            .collect()
    }
}
