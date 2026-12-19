//! Finds the address a spawned `knotrel-server` process listens on.
//!
//! Tests start the binary with `KNOTREL_ADDR=127.0.0.1:0` and
//! `LOG_FORMAT=json`, send its standard output to a [`ServerLog`], and read
//! the address the operating system assigned from the `Knotrel listening`
//! startup line. Picking a free port in the test and passing it to the server
//! raced with other tests that could bind the same port in between.
//!
//! Included with `#[path]` by the test files that spawn the binary.

#![allow(dead_code)]

use std::{
    net::SocketAddr,
    path::PathBuf,
    process::Stdio,
    sync::atomic::{AtomicUsize, Ordering},
};

/// The address to give the server so that it binds a port of its own.
pub const ANY_LOOPBACK_PORT: &str = "127.0.0.1:0";

/// The standard output of one server process, captured in a temporary file
/// that is removed when the log is dropped.
pub struct ServerLog {
    path: PathBuf,
}

impl ServerLog {
    /// Creates an empty capture file; `label` only makes the name readable.
    pub fn new(label: &str) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "knotrel-{label}-{}-{}.stdout",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::File::create(&path)
            .unwrap_or_else(|error| panic!("cannot create {}: {error}", path.display()));
        Self { path }
    }

    /// A handle that appends the child's output to the capture file.
    pub fn stdio(&self) -> Stdio {
        std::fs::OpenOptions::new()
            .append(true)
            .open(&self.path)
            .unwrap_or_else(|error| panic!("cannot open {}: {error}", self.path.display()))
            .into()
    }

    /// Everything the server wrote so far.
    pub fn text(&self) -> String {
        std::fs::read_to_string(&self.path)
            .unwrap_or_else(|error| panic!("cannot read {}: {error}", self.path.display()))
    }

    /// The bound address from the JSON startup line, once the server has
    /// written it. The line is logged after the listener is bound, so the
    /// address accepts connections from then on.
    pub fn address(&self) -> Option<SocketAddr> {
        self.text()
            .split_inclusive('\n')
            .filter(|line| line.ends_with('\n'))
            .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
            .find(|record| {
                record["fields"]["message"]
                    .as_str()
                    .is_some_and(|message| message.starts_with("Knotrel listening"))
            })
            .map(|record| {
                record["fields"]["address"]
                    .as_str()
                    .expect("the startup line carries an address")
                    .parse()
                    .expect("the startup address parses")
            })
    }
}

impl Drop for ServerLog {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}
