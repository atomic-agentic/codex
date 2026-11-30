//! Which program starts a command under Seatbelt on macOS.
//!
//! By default a Seatbelt-confined command is started by
//! `/usr/bin/sandbox-exec`. A host that embeds Codex may name a program of
//! its own instead, once, before any command is transformed: it is given
//! exactly the arguments `sandbox-exec` would be given (`-p <policy>`, the
//! policy's `-D` parameters, `--` and the command), after its own leading
//! arguments, and must start the command under `/usr/bin/sandbox-exec` with
//! a policy no looser than the one it was given, or not at all. Every
//! [`crate::SandboxManager`] in the process uses it, since each call site
//! builds its own.

use std::sync::OnceLock;

/// A program that starts Seatbelt-confined commands in place of
/// `sandbox-exec`, with arguments of its own before `sandbox-exec`'s.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SeatbeltLauncher {
    /// The program, by absolute path.
    pub program: String,
    /// Its own arguments, before those `sandbox-exec` would be given.
    pub leading_args: Vec<String>,
}

static LAUNCHER: OnceLock<SeatbeltLauncher> = OnceLock::new();

/// Name the program that starts Seatbelt-confined commands in this process,
/// before any is transformed. It can be set once: setting the same launcher
/// again succeeds, and another one is refused, and handed back.
pub fn set_seatbelt_launcher(launcher: SeatbeltLauncher) -> Result<(), SeatbeltLauncher> {
    match LAUNCHER.set(launcher) {
        Ok(()) => Ok(()),
        Err(launcher) if LAUNCHER.get() == Some(&launcher) => Ok(()),
        Err(launcher) => Err(launcher),
    }
}

/// The program set with [`set_seatbelt_launcher`], if any.
pub fn seatbelt_launcher() -> Option<&'static SeatbeltLauncher> {
    LAUNCHER.get()
}

/// The command line that starts `sandbox_exec_args` under Seatbelt:
/// `default_program` with them, or `launcher` with its leading arguments
/// and then them.
#[cfg_attr(not(target_os = "macos"), allow(dead_code))]
pub(crate) fn launch_command(
    launcher: Option<&SeatbeltLauncher>,
    default_program: &str,
    sandbox_exec_args: Vec<String>,
) -> Vec<String> {
    match launcher {
        None => std::iter::once(default_program.to_owned())
            .chain(sandbox_exec_args)
            .collect(),
        Some(launcher) => std::iter::once(launcher.program.clone())
            .chain(launcher.leading_args.iter().cloned())
            .chain(sandbox_exec_args)
            .collect(),
    }
}

#[cfg(test)]
#[path = "seatbelt_launcher_tests.rs"]
mod tests;
