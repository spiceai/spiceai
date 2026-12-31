// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.
// Modified to keep only raw IPs and the thread name.

use crate::{MAX_DEPTH, MAX_THREAD_NAME};
use bytemuck::{Pod, Zeroable};

// Zero padding terminates both fields. Only plain data may go to the spill file.
#[derive(Clone, Copy, Pod, Zeroable, PartialEq, Eq, Hash)]
#[repr(C)]
pub struct UnresolvedFrames {
    pub frames: [usize; MAX_DEPTH],
    pub thread_name: [u8; MAX_THREAD_NAME],
}
