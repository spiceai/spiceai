// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.
// Modified to use the native timeval layout and report setitimer failures.

use std::io;
use std::time::{Duration, Instant, SystemTime};

pub struct Timer {
    frequency: i32,
    start_time: SystemTime,
    start_instant: Instant,
}

fn set_timer(micros: i32) -> io::Result<()> {
    let interval = libc::timeval {
        tv_sec: 0,
        tv_usec: micros.into(),
    };
    let timer = libc::itimerval {
        it_interval: interval,
        it_value: interval,
    };
    // SAFETY: timer is initialized and valid throughout the call. No old value is requested.
    if unsafe { libc::setitimer(libc::ITIMER_PROF, &timer, std::ptr::null_mut()) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

impl Timer {
    pub fn new(frequency: i32) -> io::Result<Timer> {
        if !(2..=1_000_000).contains(&frequency) {
            return Err(io::Error::other("invalid sample frequency"));
        }
        set_timer(1_000_000 / frequency)?;
        Ok(Timer {
            frequency,
            start_time: SystemTime::now(),
            start_instant: Instant::now(),
        })
    }

    pub fn timing(&self) -> ReportTiming {
        ReportTiming {
            frequency: self.frequency,
            start_time: self.start_time,
            duration: self.start_instant.elapsed(),
        }
    }
}

impl Drop for Timer {
    fn drop(&mut self) {
        let _ = set_timer(0);
    }
}

#[derive(Clone)]
pub struct ReportTiming {
    pub frequency: i32,
    pub start_time: SystemTime,
    pub duration: Duration,
}
