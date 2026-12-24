//! The signals that ask a program to stop.

use std::fmt;
use std::io;

/// A signal that asks a program to stop.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Signal {
    /// Ctrl-C.
    Interrupt,
    /// What a service manager sends first.
    Terminate,
}

impl fmt::Display for Signal {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Interrupt => "SIGINT",
            Self::Terminate => "SIGTERM",
        })
    }
}

/// Hears every signal from [`Self::install`] on, also while nobody waits in [`Self::next`].
///
/// Two signals of one kind count as one if they come before the first is taken.
#[derive(Debug)]
pub struct Signals {
    #[cfg(unix)]
    interrupt: tokio::signal::unix::Signal,
    #[cfg(unix)]
    terminate: tokio::signal::unix::Signal,
}

impl Signals {
    /// From now on these signals don't end the process by themselves.
    ///
    /// # Errors
    ///
    /// If the system refuses a handler. The program could not be stopped in order then.
    pub fn install() -> io::Result<Self> {
        #[cfg(unix)]
        {
            use tokio::signal::unix::{signal, SignalKind};
            Ok(Self {
                interrupt: signal(SignalKind::interrupt())?,
                terminate: signal(SignalKind::terminate())?,
            })
        }
        #[cfg(not(unix))]
        Ok(Self {})
    }

    /// The next signal. Dropping the future loses none.
    pub async fn next(&mut self) -> Signal {
        #[cfg(unix)]
        // A handler lasts as long as the process, so these never say that they are over.
        tokio::select! {
            Some(()) = self.interrupt.recv() => Signal::Interrupt,
            Some(()) = self.terminate.recv() => Signal::Terminate,
            else => std::future::pending().await,
        }
        #[cfg(not(unix))]
        match tokio::signal::ctrl_c().await {
            Ok(()) => Signal::Interrupt,
            Err(_) => std::future::pending().await,
        }
    }
}

#[cfg(all(test, unix))]
mod tests {
    use std::io::{BufRead as _, BufReader, Write as _};
    use std::process::{Command, Stdio};

    use super::*;

    const CHILD: &str = "BITMAGNET_TEST_SIGNALS";

    /// In a process of its own, as the handlers and the signals are the whole process's.
    #[test]
    fn signals_that_come_while_nobody_waits_are_heard_later() {
        const NAME: &str = "signals::tests::signals_that_come_while_nobody_waits_are_heard_later";
        if std::env::var_os(CHILD).is_some() {
            return tell_the_signals();
        }
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", NAME, "--nocapture"])
            .env(CHILD, "1")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut said = BufReader::new(child.stdout.take().unwrap()).lines();
        let mut says = |start: &str| {
            said.by_ref()
                .map(Result::unwrap)
                .find_map(|line| line.find(start).map(|at| line[at..].to_owned()))
        };
        assert_eq!(says("ready").as_deref(), Some("ready"));
        for signal in ["-TERM", "-INT"] {
            let kill = Command::new("kill")
                .args([signal, &child.id().to_string()])
                .status();
            assert!(kill.unwrap().success());
        }
        writeln!(child.stdin.take().unwrap(), "now").unwrap();
        assert_eq!(says("heard").as_deref(), Some("heard SIGINT SIGTERM"));
        assert!(child.wait().unwrap().success());
    }

    fn tell_the_signals() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let _inside = runtime.enter();
        let mut signals = Signals::install().unwrap();
        println!("ready");
        std::io::stdin().lines().next().unwrap().unwrap();
        let mut heard = runtime.block_on(async {
            let two = async { [signals.next().await, signals.next().await] };
            let limit = std::time::Duration::from_secs(10);
            tokio::time::timeout(limit, two).await.expect("two signals")
        });
        heard.sort_by_key(ToString::to_string);
        println!("heard {} {}", heard[0], heard[1]);
    }
}
