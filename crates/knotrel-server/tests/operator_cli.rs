//! `knotrel-server cluster ...` runs an operator command and exits; any
//! other invocation, with no arguments in particular, starts the server
//! from the environment exactly as before (#409 W4).
//!
//! The commands that reach etcd are tested on a real three-member etcd in
//! `knotrel-cluster` (`etcd::layout2::tests::upgrade`).

use std::{
    io::{Read, Write},
    net::TcpStream,
    process::{Child, Command, Output, Stdio},
    thread::sleep,
    time::{Duration, Instant},
};

#[path = "common/listening.rs"]
mod listening;

use listening::{ANY_LOOPBACK_PORT, ServerLog};

fn command(args: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_knotrel-server"));
    command.args(args).env_clear();
    // Windows needs SYSTEMROOT for sockets, and the temporary directory.
    for name in ["LLVM_PROFILE_FILE", "SYSTEMROOT", "TEMP", "TMP"] {
        if let Ok(value) = std::env::var(name) {
            command.env(name, value);
        }
    }
    command
}

/// Runs an operator command to its end, within 30 seconds.
fn operator(args: &[&str]) -> Output {
    let mut child = command(args)
        .env("KNOTREL_ADDR", ANY_LOOPBACK_PORT)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(30);
    while child.try_wait().unwrap().is_none() {
        if Instant::now() >= deadline {
            child.kill().unwrap();
            panic!("knotrel-server {args:?} did not exit");
        }
        sleep(Duration::from_millis(20));
    }
    child.wait_with_output().unwrap()
}

/// Starts the server with `args`, waits until `GET /health` answers 200
/// and stops it.
fn serves(args: &[&str]) {
    let log = ServerLog::new("operator-cli");
    let mut child: Child = command(args)
        .env("KNOTREL_ADDR", ANY_LOOPBACK_PORT)
        .env("LOG_FORMAT", "json")
        .stdout(log.stdio())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    let address = loop {
        if let Some(status) = child.try_wait().unwrap() {
            panic!("knotrel-server {args:?} exited instead of serving: {status}");
        }
        if let Some(address) = log.address() {
            break address;
        }
        assert!(
            Instant::now() < deadline,
            "no startup line:\n{}",
            log.text()
        );
        sleep(Duration::from_millis(20));
    };
    let answer = loop {
        let mut answer = String::new();
        let got = TcpStream::connect(address).and_then(|mut stream| {
            stream.write_all(
                b"GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
            )?;
            stream.read_to_string(&mut answer)
        });
        if got.is_ok() && !answer.is_empty() {
            break answer;
        }
        assert!(Instant::now() < deadline, "no answer from {address}");
        sleep(Duration::from_millis(20));
    };
    child.kill().unwrap();
    child.wait().unwrap();
    assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
}

#[test]
fn without_arguments_the_server_starts_as_before() {
    serves(&[]);
}

#[test]
fn an_argument_other_than_cluster_is_still_ignored() {
    serves(&["serve"]);
}

#[test]
fn cluster_help_prints_the_commands_and_serves_nothing() {
    let output = operator(&["cluster", "help"]);
    assert!(output.status.success(), "{output:?}");
    let text = String::from_utf8(output.stdout).unwrap();
    for word in [
        "  init",
        "upgrade-layout prepare",
        "upgrade-layout run",
        "provision",
        "exclude",
        "generate-key",
        "assign-adoption",
    ] {
        assert!(text.contains(word), "{word}: {text}");
    }
    assert!(
        text.contains("KNOTREL_OPERATOR_ETCD_PASSWORD_FILE"),
        "{text}"
    );
}

#[test]
fn cluster_commands_fail_with_the_reason_and_status_1() {
    for (args, reason) in [
        (&["cluster", "frobnicate"][..], "unknown command"),
        (
            &["cluster", "upgrade-layout", "status"],
            "KNOTREL_CLUSTER_ETCD_ENDPOINTS is not set",
        ),
        (
            &["cluster", "upgrade-layout", "run", "--node", "n1=00"],
            "32 bytes",
        ),
    ] {
        let output = operator(args);
        assert_eq!(output.status.code(), Some(1), "{args:?}: {output:?}");
        let text = String::from_utf8(output.stderr).unwrap();
        assert!(text.starts_with("knotrel-server cluster: "), "{text}");
        assert!(text.contains(reason), "{args:?}: {text}");
        assert!(output.stdout.is_empty(), "{args:?}");
    }
}

#[test]
fn cluster_generate_key_writes_a_new_key_file() {
    let dir = std::env::temp_dir().join(format!("knotrel-operator-cli-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("n1.pk8");
    let _ = std::fs::remove_file(&path);
    let output = operator(&["cluster", "generate-key", path.to_str().unwrap()]);
    assert!(output.status.success(), "{output:?}");
    let text = String::from_utf8(output.stdout).unwrap();
    let public = text
        .lines()
        .find_map(|line| line.strip_prefix("public_key: "))
        .unwrap();
    assert_eq!(public.len(), 64, "{text}");
    assert!(!std::fs::read(&path).unwrap().is_empty());
    // A second run keeps the existing key.
    let again = operator(&["cluster", "generate-key", path.to_str().unwrap()]);
    assert_eq!(again.status.code(), Some(1));
    std::fs::remove_dir_all(&dir).unwrap();
}
