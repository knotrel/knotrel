//! `knotrel-server cluster ...` runs an operator command and exits; any
//! other invocation, with no arguments in particular, starts the server
//! from the environment exactly as before (#409 W4).
//!
//! A `cluster` command starts nothing of the server: no listener, no log,
//! whatever the server's settings say. Its exit status says how it ended:
//! 0 done, 1 refused, 2 wrong command line, 3 not decided.
//!
//! The commands that reach etcd are tested on a real three-member etcd in
//! `knotrel-cluster` (`etcd::layout2::tests::upgrade`) and in the server's
//! `cluster::layout2_etcd_tests`.

use std::{
    io::{Read, Write},
    net::{TcpListener, TcpStream},
    path::PathBuf,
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
        "assign-promotion",
    ] {
        assert!(text.contains(word), "{word}: {text}");
    }
    assert!(
        text.contains("KNOTREL_OPERATOR_ETCD_PASSWORD_FILE"),
        "{text}"
    );
}

#[test]
fn cluster_commands_fail_with_the_reason_and_their_status() {
    for (args, reason, status) in [
        (&["cluster", "frobnicate"][..], "unknown command", 2),
        (
            &["cluster", "exclude", "n1"],
            "pass --yes to go ahead, or --dry-run",
            2,
        ),
        (
            &[
                "cluster",
                "upgrade-layout",
                "run",
                "--node",
                "n1=00",
                "--yes",
            ],
            "32 bytes",
            2,
        ),
        (
            &["cluster", "upgrade-layout", "status"],
            "KNOTREL_OPERATOR_ETCD_CERT_FILE is not set",
            1,
        ),
    ] {
        let output = operator(args);
        assert_eq!(output.status.code(), Some(status), "{args:?}: {output:?}");
        let text = String::from_utf8(output.stderr).unwrap();
        assert!(text.starts_with("knotrel-server cluster: "), "{text}");
        assert!(text.contains(reason), "{args:?}: {text}");
        assert!(output.stdout.is_empty(), "{args:?}");
    }
}

/// A loopback address nothing listens on (bound, then released).
fn free_address() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().to_string()
}

fn fixture(name: &str) -> String {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/internal-tls")
        .join(name)
        .display()
        .to_string()
}

#[test]
fn a_cluster_command_ignores_the_servers_listen_settings() {
    // The server's address is taken: a server would fail to bind and say
    // so. The command neither binds nor logs.
    let taken = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = taken.local_addr().unwrap().to_string();
    let dir = std::env::temp_dir().join(format!("knotrel-operator-listen-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("key.pk8");
    let _ = std::fs::remove_file(&path);
    for args in [
        &["cluster", "help"][..],
        &["cluster", "generate-key", path.to_str().unwrap()],
    ] {
        let output = command(args)
            .env("KNOTREL_ADDR", &address)
            .env("KNOTREL_CLUSTER_INTERNAL_LISTEN", &address)
            .env("KNOTREL_METRICS", "on")
            .env("RUST_LOG", "trace")
            .output()
            .unwrap();
        assert!(output.status.success(), "{args:?}: {output:?}");
        assert!(output.stderr.is_empty(), "{args:?}: {output:?}");
    }
    drop(taken);
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn a_running_cluster_command_listens_on_no_port() {
    // etcd answers nothing (a socket that never accepts), so the command
    // stays running long enough to look: neither the server's address nor
    // its internal one accepts a connection meanwhile.
    let silent = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("https://{}", silent.local_addr().unwrap());
    let (public, internal) = (free_address(), free_address());
    let dir = std::env::temp_dir().join(format!("knotrel-operator-silent-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let password = dir.join("root-password");
    std::fs::write(&password, "not-used\n").unwrap();
    let started = Instant::now();
    let mut child = command(&["cluster", "upgrade-layout", "status"])
        .env("KNOTREL_ADDR", &public)
        .env("KNOTREL_CLUSTER_INTERNAL_LISTEN", &internal)
        .env("KNOTREL_CLUSTER_ETCD_ENDPOINTS", &endpoint)
        .env("KNOTREL_CLUSTER_ETCD_CA_FILE", fixture("ca.pem"))
        .env("KNOTREL_OPERATOR_ETCD_CERT_FILE", fixture("n1.pem"))
        .env("KNOTREL_OPERATOR_ETCD_KEY_FILE", fixture("n1-key.pem"))
        .env("KNOTREL_OPERATOR_ETCD_PASSWORD_FILE", &password)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut looked = 0;
    let deadline = started + Duration::from_secs(60);
    while child.try_wait().unwrap().is_none() {
        for address in [&public, &internal] {
            assert!(
                TcpStream::connect_timeout(&address.parse().unwrap(), Duration::from_millis(200))
                    .is_err(),
                "something listens on {address} while the command runs"
            );
        }
        looked += 1;
        if Instant::now() >= deadline {
            child.kill().unwrap();
            panic!("the command did not end");
        }
        sleep(Duration::from_millis(100));
    }
    let output = child.wait_with_output().unwrap();
    assert!(
        looked >= 3,
        "the command ended too soon to look: {output:?}"
    );
    // etcd never answered: not decided, run it again.
    assert_eq!(output.status.code(), Some(3), "{output:?}");
    let text = String::from_utf8(output.stderr).unwrap();
    assert!(text.contains("run it again"), "{text}");
    assert!(!text.contains("not-used"), "{text}");
    drop(silent);
    std::fs::remove_dir_all(&dir).unwrap();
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
    let key = std::fs::read(&path).unwrap();
    let again = operator(&["cluster", "generate-key", path.to_str().unwrap()]);
    assert_eq!(again.status.code(), Some(1));
    assert_eq!(std::fs::read(&path).unwrap(), key);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// The commands that work on a stopped node's data directory, with the
/// binary: a marked directory starts no server until the mark is removed.
#[test]
fn a_data_directory_with_its_inventory_taken_starts_no_server() {
    let dir = std::env::temp_dir().join(format!("knotrel-inventory-cli-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let data = dir.join("data");
    std::fs::create_dir_all(&data).unwrap();
    let file = dir.join("n1.inventory");
    let run = |args: &[&str]| {
        command(args)
            .env("KNOTREL_DATA_DIR", &data)
            .env("KNOTREL_CLUSTER_NODE_ID", "n1")
            .output()
            .unwrap()
    };
    let taken = run(&["cluster", "inventory", "--out", file.to_str().unwrap()]);
    assert!(taken.status.success(), "{taken:?}");
    let text = String::from_utf8(taken.stdout).unwrap();
    assert!(
        text.contains("node: n1\n") && text.contains("copies: 0\n"),
        "{text}"
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&file).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
    }
    let start = command(&[])
        .env("KNOTREL_ADDR", ANY_LOOPBACK_PORT)
        .env("KNOTREL_DATA_DIR", &data)
        .output()
        .unwrap();
    assert!(!start.status.success());
    let said = [start.stdout, start.stderr].concat();
    let said = String::from_utf8(said).unwrap();
    assert!(said.contains("repin"), "{said}");
    assert_eq!(run(&["cluster", "repin", "1f"]).status.code(), Some(2));
    assert_eq!(
        run(&["cluster", "repin", "1f", "--yes"]).status.code(),
        Some(1)
    );
    let cancelled = run(&["cluster", "inventory", "--cancel"]);
    assert!(cancelled.status.success(), "{cancelled:?}");
    let marks = std::fs::read_dir(&data).unwrap();
    assert!(
        marks
            .map(|entry| entry.unwrap().file_name())
            .all(|name| name != "catalog-rebuild.mark")
    );
    std::fs::remove_dir_all(&dir).unwrap();
}
