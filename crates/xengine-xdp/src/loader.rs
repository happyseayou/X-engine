use anyhow::{bail, Context, Result};
use std::{
    ffi::{c_char, c_void, CString},
    os::fd::RawFd,
    path::Path,
    ptr::NonNull,
};

extern "C" {
    fn xengine_xdp_loader_open(
        path: *const c_char,
        ifindex: i32,
        blocks: *const u16,
        block_count: usize,
        destination_base_port: u16,
        total_blocks: u16,
        error: *mut c_char,
        error_capacity: usize,
    ) -> *mut c_void;
    fn xengine_xdp_loader_register_socket(
        loader: *mut c_void,
        queue: u32,
        socket_fd: i32,
        error: *mut c_char,
        error_capacity: usize,
    ) -> i32;
    fn xengine_xdp_loader_close(loader: *mut c_void);
}

pub struct XdpProgram {
    handle: NonNull<c_void>,
}
unsafe impl Send for XdpProgram {}

impl XdpProgram {
    /// Loads with UPDATE_IF_NOEXIST, so an existing management-interface XDP
    /// program is never replaced.
    pub fn load(
        object: impl AsRef<Path>,
        interface: &str,
        blocks: &[u16],
        destination_base_port: u16,
        total_blocks: u16,
    ) -> Result<Self> {
        let object = CString::new(object.as_ref().as_os_str().as_encoded_bytes())
            .context("BPF object path contains NUL")?;
        let interface = CString::new(interface).context("interface contains NUL")?;
        let ifindex = unsafe { libc::if_nametoindex(interface.as_ptr()) };
        if ifindex == 0 {
            bail!("unknown interface")
        }
        let mut error = [0u8; 512];
        let handle = unsafe {
            xengine_xdp_loader_open(
                object.as_ptr(),
                ifindex as i32,
                blocks.as_ptr(),
                blocks.len(),
                destination_base_port,
                total_blocks,
                error.as_mut_ptr().cast(),
                error.len(),
            )
        };
        let handle = NonNull::new(handle).with_context(|| error_message(&error))?;
        Ok(Self { handle })
    }
    pub fn register_socket(&mut self, queue: u32, fd: RawFd) -> Result<()> {
        let mut error = [0u8; 512];
        let rc = unsafe {
            xengine_xdp_loader_register_socket(
                self.handle.as_ptr(),
                queue,
                fd,
                error.as_mut_ptr().cast(),
                error.len(),
            )
        };
        if rc == 0 {
            Ok(())
        } else {
            bail!("{}", error_message(&error))
        }
    }
}
impl Drop for XdpProgram {
    fn drop(&mut self) {
        unsafe { xengine_xdp_loader_close(self.handle.as_ptr()) }
    }
}
fn error_message(error: &[u8]) -> String {
    let end = error.iter().position(|&x| x == 0).unwrap_or(error.len());
    String::from_utf8_lossy(&error[..end]).into_owned()
}
