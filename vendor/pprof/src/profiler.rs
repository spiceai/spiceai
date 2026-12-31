// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.
// Modified for the Spice test image. See README.md.

use std::os::raw::c_int;

use nix::sys::signal;
use spin::RwLock;

use findshlibs::{Segment, SharedLibrary, TargetSharedLibrary};

use crate::collector::Collector;
use crate::error::{Error, Result};
use crate::frames::UnresolvedFrames;
use crate::report::ReportBuilder;
use crate::timer::Timer;
use crate::{MAX_DEPTH, MAX_THREAD_NAME};

static PROFILER: RwLock<Option<Profiler>> = RwLock::new(None);

pub(crate) struct Profiler {
    pub(crate) data: Collector,
    pub(crate) write_failed: bool,
    blocklist_segments: Vec<(usize, usize)>,
}

#[derive(Clone)]
pub struct ProfilerGuardBuilder {
    frequency: c_int,
    blocklist_segments: Vec<(usize, usize)>,
}

impl Default for ProfilerGuardBuilder {
    fn default() -> ProfilerGuardBuilder {
        ProfilerGuardBuilder {
            frequency: 99,
            blocklist_segments: Vec::new(),
        }
    }
}

impl ProfilerGuardBuilder {
    pub fn frequency(self, frequency: c_int) -> Self {
        Self { frequency, ..self }
    }

    pub fn blocklist<T: AsRef<str>>(self, blocklist: &[T]) -> Self {
        let mut segments = Vec::new();
        TargetSharedLibrary::each(|shlib| {
            if shlib.name().to_str().is_some_and(|name| {
                blocklist
                    .iter()
                    .any(|blocked| name.contains(blocked.as_ref()))
            }) {
                for seg in shlib.segments() {
                    let start = seg.actual_virtual_memory_address(shlib).0;
                    segments.push((start, start.saturating_add(seg.len())));
                }
            }
        });
        Self {
            blocklist_segments: segments,
            ..self
        }
    }

    pub fn build(self) -> Result<ProfilerGuard> {
        // Warm up the unwinder before installing SIGPROF. Backtrace::new would
        // also initialize the symbol resolver and load our debug information.
        let _ = backtrace::Backtrace::new_unresolved();
        let mut state = PROFILER.write();
        if state.is_some() {
            return Err(Error::Running);
        }
        let profiler = Profiler {
            data: Collector::new()?,
            write_failed: false,
            blocklist_segments: self.blocklist_segments,
        };
        profiler.register_signal_handler()?;
        *state = Some(profiler);
        drop(state);
        let mut guard = ProfilerGuard { timer: None };
        guard.timer = Some(Timer::new(self.frequency)?);
        Ok(guard)
    }
}

pub struct ProfilerGuard {
    timer: Option<Timer>,
}

impl ProfilerGuard {
    pub fn report(&self) -> ReportBuilder<'_> {
        ReportBuilder::new(&PROFILER, self.timer.as_ref().map(Timer::timing))
    }
}

impl Drop for ProfilerGuard {
    fn drop(&mut self) {
        drop(self.timer.take());
        if let Some(profiler) = PROFILER.write().take() {
            let _ = profiler.unregister_signal_handler();
        }
    }
}

struct ErrnoProtector(libc::c_int);

impl ErrnoProtector {
    fn new() -> Self {
        unsafe {
            #[cfg(target_os = "android")]
            {
                let errno = *libc::__errno();
                Self(errno)
            }
            #[cfg(target_os = "linux")]
            {
                let errno = *libc::__errno_location();
                Self(errno)
            }
            #[cfg(any(target_os = "macos", target_os = "freebsd"))]
            {
                let errno = *libc::__error();
                Self(errno)
            }
        }
    }
}

impl Drop for ErrnoProtector {
    fn drop(&mut self) {
        unsafe {
            #[cfg(target_os = "android")]
            {
                *libc::__errno() = self.0;
            }
            #[cfg(target_os = "linux")]
            {
                *libc::__errno_location() = self.0;
            }
            #[cfg(any(target_os = "macos", target_os = "freebsd"))]
            {
                *libc::__error() = self.0;
            }
        }
    }
}

#[no_mangle]
#[cfg_attr(
    not(all(any(
        target_arch = "x86_64",
        target_arch = "aarch64",
        target_arch = "riscv64",
        target_arch = "loongarch64"
    ))),
    allow(unused_variables)
)]
#[allow(clippy::unnecessary_cast)]
extern "C" fn perf_signal_handler(
    _signal: c_int,
    _siginfo: *mut libc::siginfo_t,
    ucontext: *mut libc::c_void,
) {
    let _errno = ErrnoProtector::new();

    if let Some(mut guard) = PROFILER.try_write() {
        if let Some(profiler) = guard.as_mut() {
            #[cfg(target_os = "macos")]
            let interrupted_sp;
            #[cfg(any(
                target_arch = "x86_64",
                target_arch = "aarch64",
                target_arch = "riscv64",
                target_arch = "loongarch64"
            ))]
            let interrupted = if !ucontext.is_null() {
                let ucontext: *mut libc::ucontext_t = ucontext as *mut libc::ucontext_t;

                #[cfg(all(target_arch = "x86_64", target_os = "linux"))]
                let addr =
                    unsafe { (*ucontext).uc_mcontext.gregs[libc::REG_RIP as usize] as usize };

                #[cfg(all(target_arch = "x86_64", target_os = "freebsd"))]
                let addr = unsafe { (*ucontext).uc_mcontext.mc_rip as usize };

                #[cfg(all(target_arch = "x86_64", target_os = "macos"))]
                let addr = unsafe {
                    let mcontext = (*ucontext).uc_mcontext;
                    if mcontext.is_null() {
                        return;
                    }
                    interrupted_sp = (*mcontext).__ss.__rsp as usize;
                    (*mcontext).__ss.__rip as usize
                };

                #[cfg(all(
                    target_arch = "aarch64",
                    any(target_os = "android", target_os = "linux")
                ))]
                let addr = unsafe { (*ucontext).uc_mcontext.pc as usize };

                #[cfg(all(target_arch = "aarch64", target_os = "freebsd"))]
                let addr = unsafe { (*ucontext).mc_gpregs.gp_elr as usize };

                #[cfg(all(target_arch = "aarch64", target_os = "macos"))]
                let addr = unsafe {
                    let mcontext = (*ucontext).uc_mcontext;
                    if mcontext.is_null() {
                        return;
                    }
                    interrupted_sp = (*mcontext).__ss.__sp as usize;
                    (*mcontext).__ss.__pc as usize
                };

                #[cfg(all(target_arch = "riscv64", target_os = "linux"))]
                let addr = unsafe { (*ucontext).uc_mcontext.__gregs[libc::REG_PC] as usize };

                #[cfg(all(target_arch = "loongarch64", target_os = "linux"))]
                let addr = unsafe { (*ucontext).uc_mcontext.__pc as usize };

                if profiler.is_blocklisted(addr) {
                    return;
                }
                addr
            } else {
                return;
            };
            #[cfg(not(any(
                target_arch = "x86_64",
                target_arch = "aarch64",
                target_arch = "riscv64",
                target_arch = "loongarch64"
            )))]
            let interrupted = 0;

            // Skip the signal handler and trampoline without resolving any symbols.
            // If unwinding stops at the signal, retain the interrupted PC alone.
            let mut frames = [0; MAX_DEPTH];
            let mut slots = frames.iter_mut();
            // Darwin reports the first return address with the trampoline's
            // stack pointer. Keep it when we cross back onto the interrupted stack.
            #[cfg(target_os = "macos")]
            let mut caller = None;
            #[cfg(target_os = "macos")]
            if let Some(slot) = slots.next() {
                *slot = interrupted;
            }
            // SAFETY: pprof's try_write guard serializes unwinding across samples.
            // We only copy addresses and never resolve symbols in the handler.
            unsafe {
                backtrace::trace_unsynchronized(|frame| {
                    let ip = frame.ip() as usize;
                    #[cfg(target_os = "macos")]
                    if slots.len() == MAX_DEPTH - 1 {
                        if (frame.sp() as usize) < interrupted_sp {
                            caller = Some(ip);
                            return true;
                        }
                        if ip == interrupted {
                            caller = None;
                            return true;
                        }
                        if let Some(pc) = caller.filter(|pc| *pc != interrupted && *pc != 0) {
                            if let Some(slot) = slots.next() {
                                *slot = pc;
                            }
                        }
                    }
                    #[cfg(target_os = "linux")]
                    if slots.len() == MAX_DEPTH && interrupted != 0 && ip != interrupted {
                        return true;
                    }
                    if ip == 0 {
                        return false;
                    }
                    if let Some(slot) = slots.next() {
                        *slot = ip;
                    }
                    slots.len() > 0
                });
            }
            if frames[0] == 0 {
                if interrupted == 0 {
                    return;
                }
                frames[0] = interrupted;
            }
            let mut name = [0u8; MAX_THREAD_NAME];
            // SAFETY: the current thread is live and name has exactly the supplied size.
            unsafe {
                libc::pthread_getname_np(
                    libc::pthread_self(),
                    name.as_mut_ptr().cast(),
                    name.len(),
                );
            }
            profiler.sample(UnresolvedFrames {
                frames,
                thread_name: name,
            });
        }
    }
}

impl Profiler {
    fn is_blocklisted(&self, addr: usize) -> bool {
        self.blocklist_segments
            .iter()
            .any(|&(start, end)| (start..end).contains(&addr))
    }

    fn register_signal_handler(&self) -> Result<()> {
        let handler = signal::SigHandler::SigAction(perf_signal_handler);
        let sigaction = signal::SigAction::new(
            handler,
            // SA_RESTART will only restart a syscall when it's safe to do so,
            // e.g. when it's a blocking read(2) or write(2). See man 7 signal.
            signal::SaFlags::SA_SIGINFO | signal::SaFlags::SA_RESTART,
            signal::SigSet::empty(),
        );
        unsafe { signal::sigaction(signal::SIGPROF, &sigaction) }?;

        Ok(())
    }

    fn unregister_signal_handler(&self) -> Result<()> {
        let handler = signal::SigHandler::SigIgn;
        unsafe { signal::signal(signal::SIGPROF, handler) }?;

        Ok(())
    }

    // This function has to be AS-safe
    fn sample(&mut self, frames: UnresolvedFrames) {
        if self.data.add(frames, 1).is_err() {
            self.write_failed = true;
        }
    }
}
