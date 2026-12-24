//! Runs an unmodified program, and stops it at each system call by which it publishes files.
//!
//! [`Traced::run`] lets the program go on until it is about to sync, rename, link or delete
//! something in a directory tree. What it syncs is told to the [`Disk`], which knows what a
//! power cut leaves. The call it is stopped at can be made to fail, and the program can be
//! killed there. All of it is `ptrace`, so the program needs no hook and no other library.
//!
//! The program's clock can be set. Linux answers `clock_gettime` without a system call, so the
//! program is started without that shortcut.

use std::collections::HashMap;
use std::ffi::OsStr;
use std::fs::File;
use std::io;
use std::mem::MaybeUninit;
use std::os::unix::ffi::OsStrExt as _;
use std::os::unix::fs::FileExt as _;
use std::os::unix::process::{CommandExt as _, ExitStatusExt as _};
use std::path::{Path, PathBuf};
use std::process::{Command, ExitStatus};
use std::ptr::null_mut;
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{bail, ensure, Context as _, Result};
use libc::{c_long, pid_t};

use super::disk::Disk;

/// How long a program may run without a system call that matters here.
const TIMEOUT: Duration = Duration::from_secs(60);

/// The file that a command locks while it publishes. It also locks the directory it writes to,
/// but nobody waits for that.
const TURN: &str = ".manifest.lock";

/// A system call that publishes something, or takes it back.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Op {
    /// Of a file or a directory.
    Sync(PathBuf),
    Rename(PathBuf, PathBuf),
    /// A new symbolic or hard link.
    Link(PathBuf),
    Delete(PathBuf),
}

/// Makes the program behave like a broken one. A test that does not notice proves nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Bug {
    None,
    /// The program never syncs the contents of a file.
    SyncsNoFiles,
    /// The program never syncs a directory.
    SyncsNoDirectories,
    /// The program goes on after a sync or a rename that failed.
    IgnoresFailures,
    /// The program puts no file in the place of a name, and says that it did.
    NamesNothing,
}

/// Why the program does not go on.
#[derive(Debug)]
pub(crate) enum Stop {
    /// It is about to make this call.
    At(Op),
    /// It waits for a lock that another program has.
    Locked,
    Ended(ExitStatus),
}

enum Request {
    Run,
    /// The call that it is stopped at does nothing, and returns an error.
    Fail,
    Kill,
}

/// A running program. Dropping it kills it.
pub(crate) struct Traced {
    requests: Sender<Request>,
    stops: Receiver<Result<Stop>>,
    pid: pid_t,
}

impl Traced {
    /// Starts the program, and runs it up to its first stop. `clock` is the time that it sees,
    /// in epoch seconds.
    pub(crate) fn start(
        command: Command,
        disk: Arc<Mutex<Disk>>,
        clock: i64,
        bug: Bug,
    ) -> Result<(Self, Stop)> {
        let (requests, asked) = mpsc::channel();
        let (answer, stops) = mpsc::channel();
        let (send_pid, pid) = mpsc::channel();
        // Only the thread that started a program may trace it.
        std::thread::spawn(move || {
            let mut tracer = match Tracer::start(command, disk, clock, bug) {
                Ok(tracer) => tracer,
                Err(error) => {
                    let _ = answer.send(Err(error));
                    return;
                }
            };
            let _ = send_pid.send(tracer.pid);
            for request in asked {
                let stop = match request {
                    Request::Run => tracer.run(false),
                    Request::Fail => tracer.run(true),
                    Request::Kill => tracer.kill(),
                };
                if answer.send(stop).is_err() {
                    break;
                }
            }
            let _ = tracer.kill();
        });
        let Ok(pid) = pid.recv() else {
            let failed = stops.recv().context("the tracer ended")?;
            return Err(failed.err().context("the tracer ended")?);
        };
        let traced = Self {
            requests,
            stops,
            pid,
        };
        let stop = traced.ask(Request::Run)?;
        Ok((traced, stop))
    }

    /// Makes the call that it is stopped at, and goes on to the next stop.
    pub(crate) fn run(&self) -> Result<Stop> {
        self.ask(Request::Run)
    }

    /// The same, and the call that it is stopped at fails with an I/O error.
    pub(crate) fn fail(&self) -> Result<Stop> {
        self.ask(Request::Fail)
    }

    /// `SIGKILL`.
    pub(crate) fn kill(self) -> Result<()> {
        self.ask(Request::Kill).map(|_| ())
    }

    /// Whether it has the lock with which commands take turns, or waits for it.
    pub(crate) fn takes_its_turn(&self) -> Result<bool> {
        for file in std::fs::read_dir(format!("/proc/{}/fd", self.pid))? {
            // Others may be closed in the meantime.
            if std::fs::read_link(file?.path()).is_ok_and(|path| path.ends_with(TURN)) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn ask(&self, request: Request) -> Result<Stop> {
        self.requests
            .send(request)
            .ok()
            .context("the tracer ended")?;
        match self.stops.recv_timeout(TIMEOUT) {
            Ok(stop) => stop,
            Err(_) => {
                // SAFETY: only a signal, to a process that is not yet waited for.
                unsafe { libc::kill(self.pid, libc::SIGKILL) };
                bail!("the program did nothing for {TIMEOUT:?}")
            }
        }
    }
}

/// A call between its entry and its exit.
#[derive(Debug, Clone)]
enum Call {
    Op(Op),
    /// `flock` on this file, which is the one for turns.
    Lock(PathBuf),
    /// The clock is written to this address.
    Clock(u64),
    /// The file is emptied.
    Truncate,
    Other,
}

struct Tracer {
    pid: pid_t,
    root: PathBuf,
    disk: Arc<Mutex<Disk>>,
    clock: i64,
    bug: Bug,
    /// The calls that threads are in, and whether each must fail.
    calls: HashMap<pid_t, (Call, bool)>,
    /// The thread that is stopped at the entry of a call.
    held: Option<pid_t>,
    ended: Option<ExitStatus>,
}

impl Tracer {
    fn start(mut command: Command, disk: Arc<Mutex<Disk>>, clock: i64, bug: Bug) -> Result<Self> {
        // SAFETY: between fork and exec, this only makes one system call.
        unsafe {
            command.pre_exec(|| check(libc::ptrace(libc::PTRACE_TRACEME)));
        }
        #[allow(clippy::zombie_processes)] // `wait` reaps it.
        let pid = pid_t::try_from(command.spawn().context("starting the program")?.id())?;
        let root = disk.lock().expect("the disk").root().to_owned();
        let tracer = Self {
            pid,
            root,
            disk,
            clock,
            bug,
            calls: HashMap::new(),
            held: None,
            ended: None,
        };
        let (stopped, status) = tracer.wait()?;
        ensure!(
            stopped == pid && libc::WIFSTOPPED(status),
            "the program did not start: {status:#x}"
        );
        let options = libc::PTRACE_O_TRACESYSGOOD
            | libc::PTRACE_O_TRACECLONE
            | libc::PTRACE_O_TRACEFORK
            | libc::PTRACE_O_TRACEVFORK
            | libc::PTRACE_O_TRACEEXEC
            | libc::PTRACE_O_EXITKILL;
        tracer.ptrace(libc::PTRACE_SETOPTIONS, pid, c_long::from(options))?;
        tracer.hide_the_fast_clock()?;
        tracer.ptrace(libc::PTRACE_SYSCALL, pid, 0)?;
        Ok(tracer)
    }

    fn ptrace(&self, request: libc::c_uint, thread: pid_t, data: c_long) -> io::Result<()> {
        // SAFETY: these requests take a number, and read or write no memory of this process.
        check(unsafe { libc::ptrace(request, thread, null_mut::<u8>(), data) })
    }

    /// Waits for a thread of this program only, whatever other programs are traced.
    fn wait(&self) -> io::Result<(pid_t, i32)> {
        let mut status = 0;
        loop {
            // SAFETY: `status` is a valid place for the answer.
            let thread =
                unsafe { libc::waitpid(-1, &mut status, libc::__WALL | libc::__WNOTHREAD) };
            if thread > 0 {
                return Ok((thread, status));
            }
            let error = io::Error::last_os_error();
            if error.kind() != io::ErrorKind::Interrupted {
                return Err(error);
            }
        }
    }

    fn registers(&self, thread: pid_t) -> io::Result<libc::user_regs_struct> {
        let mut registers = MaybeUninit::<libc::user_regs_struct>::uninit();
        // SAFETY: the kernel fills the struct if the call succeeds.
        unsafe {
            check(libc::ptrace(
                libc::PTRACE_GETREGS,
                thread,
                null_mut::<u8>(),
                registers.as_mut_ptr(),
            ))?;
            Ok(registers.assume_init())
        }
    }

    /// Whether the thread stopped at the entry of a system call, and not at its exit.
    fn is_entry(&self, thread: pid_t) -> io::Result<bool> {
        let mut info = MaybeUninit::<libc::ptrace_syscall_info>::zeroed();
        let size = size_of::<libc::ptrace_syscall_info>();
        // SAFETY: the kernel writes at most `size` bytes, and zeros are a valid struct.
        let info = unsafe {
            check(libc::ptrace(
                libc::PTRACE_GET_SYSCALL_INFO,
                thread,
                size,
                info.as_mut_ptr(),
            ))?;
            info.assume_init()
        };
        Ok(info.op == libc::PTRACE_SYSCALL_INFO_ENTRY)
    }

    fn set_registers(&self, thread: pid_t, registers: &libc::user_regs_struct) -> io::Result<()> {
        // SAFETY: the kernel only reads the struct.
        check(unsafe {
            libc::ptrace(
                libc::PTRACE_SETREGS,
                thread,
                null_mut::<u8>(),
                std::ptr::from_ref(registers),
            )
        })
    }

    fn memory(&self) -> io::Result<File> {
        File::options()
            .read(true)
            .write(true)
            .open(format!("/proc/{}/mem", self.pid))
    }

    fn read_word(memory: &File, at: u64) -> io::Result<u64> {
        let mut word = [0; 8];
        memory.read_exact_at(&mut word, at)?;
        Ok(u64::from_ne_bytes(word))
    }

    fn read_text(&self, at: u64) -> io::Result<Vec<u8>> {
        let memory = self.memory()?;
        let mut text = Vec::new();
        loop {
            let mut byte = [0];
            memory.read_exact_at(&mut byte, at + text.len() as u64)?;
            if byte[0] == 0 {
                return Ok(text);
            }
            text.push(byte[0]);
        }
    }

    /// At its start, the program finds the address of the kernel's own `clock_gettime` in a list
    /// above its arguments and environment. Without it, it makes the system call.
    fn hide_the_fast_clock(&self) -> io::Result<()> {
        const END: u64 = 0;
        const IGNORE: u64 = 1;
        const SYSINFO_EHDR: u64 = 33;
        let memory = self.memory()?;
        let stack = self.registers(self.pid)?.rsp;
        let arguments = Self::read_word(&memory, stack)?;
        let mut at = stack + 8 * (arguments + 2);
        while Self::read_word(&memory, at)? != 0 {
            at += 8;
        }
        at += 8;
        loop {
            match Self::read_word(&memory, at)? {
                END => return Ok(()),
                SYSINFO_EHDR => return memory.write_all_at(&IGNORE.to_ne_bytes(), at),
                _ => at += 16,
            }
        }
    }

    /// The path that an open file, or a directory given to an `*at` call, had when it was opened.
    fn path_of(&self, file: u64) -> io::Result<PathBuf> {
        let file = file as i32;
        if file == libc::AT_FDCWD {
            return std::fs::read_link(format!("/proc/{}/cwd", self.pid));
        }
        std::fs::read_link(self.link_of(file))
    }

    fn link_of(&self, file: i32) -> PathBuf {
        PathBuf::from(format!("/proc/{}/fd/{file}", self.pid))
    }

    fn path_at(&self, dir: u64, text: u64) -> io::Result<PathBuf> {
        let path = self.read_text(text)?;
        let path = Path::new(OsStr::from_bytes(&path));
        if path.is_absolute() {
            return Ok(path.to_owned());
        }
        Ok(self.path_of(dir)?.join(path))
    }

    /// What a thread is about to do. `sync` and `syncfs` are not known here, so they count for
    /// nothing.
    fn call(&self, thread: pid_t) -> io::Result<Call> {
        let registers = self.registers(thread)?;
        let [a, b, c, d] = [registers.rdi, registers.rsi, registers.rdx, registers.r10];
        let here = libc::AT_FDCWD as u64;
        #[allow(clippy::cast_possible_wrap)]
        let op = match registers.orig_rax as c_long {
            libc::SYS_fsync | libc::SYS_fdatasync => Op::Sync(self.path_of(a)?),
            libc::SYS_rename => Op::Rename(self.path_at(here, a)?, self.path_at(here, b)?),
            libc::SYS_renameat | libc::SYS_renameat2 => {
                Op::Rename(self.path_at(a, b)?, self.path_at(c, d)?)
            }
            libc::SYS_symlink | libc::SYS_link => Op::Link(self.path_at(here, b)?),
            libc::SYS_symlinkat => Op::Link(self.path_at(b, c)?),
            libc::SYS_linkat => Op::Link(self.path_at(c, d)?),
            libc::SYS_unlink | libc::SYS_rmdir => Op::Delete(self.path_at(here, a)?),
            libc::SYS_unlinkat => Op::Delete(self.path_at(a, b)?),
            libc::SYS_open if b as i32 & libc::O_TRUNC != 0 => return Ok(Call::Truncate),
            libc::SYS_openat if c as i32 & libc::O_TRUNC != 0 => return Ok(Call::Truncate),
            libc::SYS_flock
                if b as i32 & libc::LOCK_EX != 0 && self.path_of(a)?.ends_with(TURN) =>
            {
                return Ok(Call::Lock(self.link_of(a as i32)));
            }
            libc::SYS_clock_gettime if a as i32 == libc::CLOCK_REALTIME => {
                return Ok(Call::Clock(b));
            }
            _ => return Ok(Call::Other),
        };
        let (Op::Sync(path) | Op::Rename(_, path) | Op::Link(path) | Op::Delete(path)) = &op;
        Ok(if path.starts_with(&self.root) {
            Call::Op(op)
        } else {
            Call::Other
        })
    }

    /// Whether another program has the lock. This one is stopped, and does not wait yet.
    fn is_locked(file: &Path) -> io::Result<bool> {
        use std::os::fd::AsRawFd as _;
        // A new description of the file, which gives the lock back when it is closed.
        let file = File::open(file)?;
        // SAFETY: the file is open.
        let locked = check(c_long::from(unsafe {
            libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB)
        }));
        match locked {
            Ok(()) => Ok(false),
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => Ok(true),
            Err(error) => Err(error),
        }
    }

    fn run(&mut self, fails: bool) -> Result<Stop> {
        if let Some(status) = self.ended {
            return Ok(Stop::Ended(status));
        }
        if let Some(thread) = self.held {
            match self.calls.get_mut(&thread) {
                Some((Call::Lock(file), _)) if Self::is_locked(file)? => return Ok(Stop::Locked),
                Some((Call::Op(_), must_fail)) if fails => {
                    *must_fail = true;
                    self.skip(thread)?;
                }
                Some((Call::Op(Op::Rename(..)), _)) if self.bug == Bug::NamesNothing => {
                    self.skip(thread)?;
                }
                _ => {}
            }
            self.held = None;
            self.ptrace(libc::PTRACE_SYSCALL, thread, 0)?;
        }
        loop {
            let (thread, status) = self.wait()?;
            if !libc::WIFSTOPPED(status) {
                self.calls.remove(&thread);
                if thread == self.pid {
                    let status = ExitStatus::from_raw(status);
                    self.ended = Some(status);
                    return Ok(Stop::Ended(status));
                }
                continue;
            }
            let mut signal = libc::WSTOPSIG(status);
            if signal == libc::SIGTRAP | 0x80 {
                signal = 0;
                match self.calls.remove(&thread) {
                    Some((call, failed)) => {
                        ensure!(!self.is_entry(thread)?, "an entry inside of {call:?}");
                        self.leave(thread, &call, failed)?;
                    }
                    None => {
                        // A thread that is killed has no registers any more.
                        let Ok(call) = self.call(thread) else {
                            let _ = self.ptrace(libc::PTRACE_SYSCALL, thread, 0);
                            continue;
                        };
                        self.calls.insert(thread, (call.clone(), false));
                        let stop = match call {
                            Call::Op(op) => Some(Stop::At(op)),
                            Call::Lock(file) if Self::is_locked(&file)? => Some(Stop::Locked),
                            _ => None,
                        };
                        if let Some(stop) = stop {
                            self.held = Some(thread);
                            return Ok(stop);
                        }
                    }
                }
            } else if signal == libc::SIGTRAP || signal == libc::SIGSTOP {
                // A new thread or program, which the options above announce.
                signal = 0;
            }
            // The thread may have been killed in the meantime. Then `wait` says so.
            let _ = self.ptrace(libc::PTRACE_SYSCALL, thread, c_long::from(signal));
        }
    }

    /// The thread is at the entry of a call, and makes none.
    fn skip(&self, thread: pid_t) -> io::Result<()> {
        let mut registers = self.registers(thread)?;
        registers.orig_rax = u64::MAX;
        self.set_registers(thread, &registers)
    }

    /// A call has returned.
    fn leave(&self, thread: pid_t, call: &Call, failed: bool) -> Result<()> {
        let mut registers = self.registers(thread)?;
        let is_rename = matches!(call, Call::Op(Op::Rename(..)));
        if failed || is_rename && self.bug == Bug::NamesNothing {
            let says_so = failed && self.bug != Bug::IgnoresFailures;
            registers.rax = if says_so { -i64::from(libc::EIO) } else { 0 } as u64;
            self.set_registers(thread, &registers)?;
        }
        #[allow(clippy::cast_possible_wrap)]
        let result = registers.rax as i64;
        let mut disk = self.disk.lock().expect("the disk");
        match call {
            // The file may have been renamed since it was opened, so it is read from here.
            Call::Op(Op::Sync(_)) => {
                let file = self.link_of(registers.rdi as i32);
                let hidden = if file.is_dir() {
                    Bug::SyncsNoDirectories
                } else {
                    Bug::SyncsNoFiles
                };
                if failed {
                    disk.lose(&file)?;
                } else if result == 0 && self.bug != hidden {
                    disk.sync(&file)?;
                }
            }
            #[allow(clippy::cast_possible_truncation)]
            Call::Truncate if result >= 0 => disk.truncate(&self.link_of(result as i32))?,
            Call::Clock(at) if result == 0 => {
                self.memory()?
                    .write_all_at(&self.clock.to_ne_bytes(), *at)?;
            }
            _ => {}
        }
        Ok(())
    }

    fn kill(&mut self) -> Result<Stop> {
        // SAFETY: only a signal, to a process that is not yet waited for.
        if self.ended.is_none() {
            unsafe { libc::kill(self.pid, libc::SIGKILL) };
        }
        while self.ended.is_none() {
            let (thread, status) = self.wait()?;
            if thread == self.pid && !libc::WIFSTOPPED(status) {
                self.ended = Some(ExitStatus::from_raw(status));
            }
        }
        Ok(Stop::Ended(self.ended.context("it ended")?))
    }
}

fn check(result: c_long) -> io::Result<()> {
    if result < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}
