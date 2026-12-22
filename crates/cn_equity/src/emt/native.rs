//! Safe wrapper over the C++ bridge to the official L2 SDK.

use super::config::{Config, ReceiveMode};
use super::normalize::Market;
use super::raw::{RawSnap, RawTick, SSE, SZSE};
use anyhow::{ensure, Context, Result};
use crossbeam_channel::{Receiver, Sender};
use std::ffi::{c_char, c_void, CStr, CString};
use std::net::SocketAddrV4;
use std::ptr::NonNull;
use std::sync::atomic::{AtomicU64, Ordering};

#[repr(C)]
struct RawChannel {
    quote_type: i32,
    efvi: i32,
    rx_cpu: i32,
    handle_cpu: i32,
    rx_buffer: i32,
    queue: i32,
    port: u16,
    interface: *const c_char,
    multicast_ip: *const c_char,
}
extern "C" {
    fn emt_l2_tick_size() -> usize;
    fn emt_l2_snap_size() -> usize;
    fn emt_l2_create(
        library: *const c_char,
        log_file: *const c_char,
        tick: unsafe extern "C" fn(*mut c_void, *const RawTick),
        snap: unsafe extern "C" fn(*mut c_void, *const RawSnap),
        context: *mut c_void,
        error: *mut c_char,
        size: usize,
    ) -> *mut c_void;
    fn emt_l2_destroy(handle: *mut c_void);
    fn emt_l2_version(handle: *mut c_void, out: *mut c_char, size: usize) -> i32;
    fn emt_l2_login(
        handle: *mut c_void,
        ip: *const c_char,
        port: u16,
        user: *const c_char,
        password: *const c_char,
    ) -> i32;
    fn emt_l2_configure(handle: *mut c_void, channels: *const RawChannel, count: usize) -> i32;
    fn emt_l2_start(handle: *mut c_void) -> i32;
    fn emt_l2_unknown_ticks(handle: *mut c_void) -> u64;
    fn emt_l2_rebuild_sze(
        handle: *mut c_void,
        ip: *const c_char,
        port: u16,
        channel: u32,
        begin: u64,
        end: u64,
    ) -> i32;
    fn emt_l2_rebuild_sse(
        handle: *mut c_void,
        ip: *const c_char,
        port: u16,
        category: u32,
        channel: u32,
        begin: u64,
        end: u64,
    ) -> i32;
}

/// The SDK does not document which thread serves which callback, so the
/// producer side is multi-producer. A full queue drops and counts; it never
/// blocks the SDK.
struct Queue<T> {
    sender: Sender<T>,
    dropped: AtomicU64,
}
impl<T> Queue<T> {
    fn new(capacity: usize) -> (Self, Receiver<T>) {
        let (sender, receiver) = crossbeam_channel::bounded(capacity);
        let dropped = AtomicU64::new(0);
        (Self { sender, dropped }, receiver)
    }
    fn push(&self, value: T) {
        if self.sender.try_send(value).is_err() {
            self.dropped.fetch_add(1, Ordering::Relaxed);
        }
    }
}
struct CallbackContext {
    sse_ticks: Queue<RawTick>,
    szse_ticks: Queue<RawTick>,
    snaps: Queue<RawSnap>,
}
unsafe extern "C" fn on_tick(context: *mut c_void, tick: *const RawTick) {
    let (context, tick) = unsafe { (&*context.cast::<CallbackContext>(), *tick) };
    match tick.market {
        SSE => context.sse_ticks.push(tick),
        SZSE => context.szse_ticks.push(tick),
        _ => {}
    }
}
unsafe extern "C" fn on_snap(context: *mut c_void, snap: *const RawSnap) {
    let (context, snap) = unsafe { (&*context.cast::<CallbackContext>(), *snap) };
    context.snaps.push(snap);
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Drops {
    pub sse_ticks: u64,
    pub szse_ticks: u64,
    pub snaps: u64,
    /// SZSE tick callbacks that were neither an order nor an execution.
    pub unknown_ticks: u64,
}
pub struct Native {
    handle: NonNull<c_void>,
    // Dropped after `handle` is destroyed in Drop.
    context: Box<CallbackContext>,
    pub sse_ticks: Receiver<RawTick>,
    pub szse_ticks: Receiver<RawTick>,
    pub snaps: Receiver<RawSnap>,
}
impl Native {
    /// Loads the SDK and creates its API object. No network access.
    pub fn new(config: &Config) -> Result<Self> {
        ensure!(
            unsafe { emt_l2_tick_size() } == std::mem::size_of::<RawTick>()
                && unsafe { emt_l2_snap_size() } == std::mem::size_of::<RawSnap>(),
            "EMT L2 FFI layout mismatch"
        );
        let (sse, sse_ticks) = Queue::new(config.tick_capacity);
        let (szse, szse_ticks) = Queue::new(config.tick_capacity);
        let (snap, snaps) = Queue::new(config.snap_capacity);
        let context = Box::new(CallbackContext {
            sse_ticks: sse,
            szse_ticks: szse,
            snaps: snap,
        });
        let library = path(&config.sdk_library)?;
        let log_file = path(&config.log_file)?;
        let mut error = [0 as c_char; 512];
        let handle = unsafe {
            emt_l2_create(
                library.as_ptr(),
                log_file.as_ptr(),
                on_tick,
                on_snap,
                (&*context as *const CallbackContext).cast_mut().cast(),
                error.as_mut_ptr(),
                error.len(),
            )
        };
        let handle = NonNull::new(handle).with_context(|| {
            let error = unsafe { CStr::from_ptr(error.as_ptr()) };
            format!("create EMT L2 API: {}", error.to_string_lossy())
        })?;
        Ok(Self {
            handle,
            context,
            sse_ticks,
            szse_ticks,
            snaps,
        })
    }
    pub fn version(&self) -> Result<String> {
        let mut out = [0 as c_char; 256];
        let code = unsafe { emt_l2_version(self.handle.as_ptr(), out.as_mut_ptr(), out.len()) };
        ensure!(code == 0, "read EMT L2 SDK version");
        Ok(unsafe { CStr::from_ptr(out.as_ptr()) }
            .to_string_lossy()
            .into_owned())
    }
    /// Logs in, configures the channels and starts reception, in SDK order.
    pub fn connect(&self, config: &Config, user: &CStr, password: &CStr) -> Result<()> {
        let (ip, port) = endpoint(config.gateway)?;
        let code = unsafe {
            emt_l2_login(
                self.handle.as_ptr(),
                ip.as_ptr(),
                port,
                user.as_ptr(),
                password.as_ptr(),
            )
        };
        ensure!(code == 0, "EMT L2 login failed with code {code}");

        let names = config
            .channels
            .iter()
            .map(|c| {
                Ok((
                    CString::new(c.interface.as_str())?,
                    endpoint(c.multicast)?.0,
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        let cpu = |cpu: Option<u16>| cpu.map_or(-1, i32::from);
        let channels: Vec<_> = config
            .channels
            .iter()
            .zip(&names)
            .map(|(c, (interface, ip))| RawChannel {
                quote_type: c.quote_type.sdk_value(),
                efvi: (c.mode == ReceiveMode::Efvi).into(),
                rx_cpu: cpu(c.rx_cpu),
                handle_cpu: cpu(c.handle_cpu),
                rx_buffer: c.rx_buffer,
                queue: c.queue,
                port: c.multicast.port(),
                interface: interface.as_ptr(),
                multicast_ip: ip.as_ptr(),
            })
            .collect();
        let code =
            unsafe { emt_l2_configure(self.handle.as_ptr(), channels.as_ptr(), channels.len()) };
        ensure!(
            code == 0,
            "EMT L2 channel configuration failed with code {code}"
        );
        let code = unsafe { emt_l2_start(self.handle.as_ptr()) };
        ensure!(code == 0, "EMT L2 start failed with code {code}");
        Ok(())
    }
    /// Requests the inclusive range `begin..=end`. Replayed ticks arrive on the
    /// market's tick queue with `rebuilt` set. `category` is SSE-only.
    pub fn rebuild(
        &self,
        server: SocketAddrV4,
        market: Market,
        category: u32,
        channel: u16,
        begin: u64,
        end: u64,
    ) -> Result<()> {
        ensure!(begin >= 1 && begin <= end, "invalid EMT rebuild range");
        let (ip, port) = endpoint(server)?;
        let (handle, channel) = (self.handle.as_ptr(), channel.into());
        let code = unsafe {
            match market {
                Market::Sse => {
                    emt_l2_rebuild_sse(handle, ip.as_ptr(), port, category, channel, begin, end)
                }
                Market::Szse => emt_l2_rebuild_sze(handle, ip.as_ptr(), port, channel, begin, end),
            }
        };
        ensure!(
            code == 0,
            "EMT {} rebuild of channel {channel} [{begin}, {end}] failed with code {code}",
            market.as_str()
        );
        Ok(())
    }
    pub fn drops(&self) -> Drops {
        let load = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        Drops {
            sse_ticks: load(&self.context.sse_ticks.dropped),
            szse_ticks: load(&self.context.szse_ticks.dropped),
            snaps: load(&self.context.snaps.dropped),
            unknown_ticks: unsafe { emt_l2_unknown_ticks(self.handle.as_ptr()) },
        }
    }
}
impl Drop for Native {
    fn drop(&mut self) {
        unsafe { emt_l2_destroy(self.handle.as_ptr()) };
    }
}
fn path(path: &std::path::Path) -> Result<CString> {
    Ok(CString::new(path.to_str().context("non-UTF8 EMT path")?)?)
}
fn endpoint(address: SocketAddrV4) -> Result<(CString, u16)> {
    Ok((CString::new(address.ip().to_string())?, address.port()))
}
