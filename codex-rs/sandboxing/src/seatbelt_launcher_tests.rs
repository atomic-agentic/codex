use super::SeatbeltLauncher;
use super::launch_command;
use pretty_assertions::assert_eq;

fn args() -> Vec<String> {
    [
        "-p",
        "(version 1)",
        "-DWRITABLE_ROOT_0=/tmp/w",
        "--",
        "/bin/echo",
        "hi",
    ]
    .map(str::to_owned)
    .to_vec()
}

#[test]
fn without_a_launcher_sandbox_exec_starts_the_command() {
    let mut expected = vec!["/usr/bin/sandbox-exec".to_owned()];
    expected.extend(args());
    assert_eq!(
        launch_command(None, "/usr/bin/sandbox-exec", args()),
        expected
    );
}

#[test]
fn a_launcher_gets_its_own_arguments_then_sandbox_execs() {
    let launcher = SeatbeltLauncher {
        program: "/opt/host/bin/host".to_owned(),
        leading_args: vec!["--run-as-seatbelt-launcher".to_owned()],
    };
    let mut expected = vec![
        "/opt/host/bin/host".to_owned(),
        "--run-as-seatbelt-launcher".to_owned(),
    ];
    expected.extend(args());
    assert_eq!(
        launch_command(Some(&launcher), "/usr/bin/sandbox-exec", args()),
        expected
    );
}
