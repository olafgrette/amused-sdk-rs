//! Appendix D Unix-stream framing and `SCM_RIGHTS` descriptor handoff.
//!
//! Frame format: 4-byte unsigned big-endian payload length (`1..=1_048_576`)
//! followed by that many bytes of UTF-8 JSON (a single JSON-RPC 2.0 object).
//!
//! When attaching a file descriptor to a frame, **only byte 0 of the 4-byte
//! length prefix** is sent with one `SOL_SOCKET/SCM_RIGHTS` descriptor. After
//! `sendmsg` accepts that single byte, the sender immediately closes its copy
//! of the FD and transmits the remaining 3 prefix bytes and JSON payload
//! without ancillary data.
//!
//! When receiving, every read uses `recvmsg(..., MSG_CMSG_CLOEXEC)` with
//! ancillary space and is strictly bounded to the remaining bytes of its phase
//! (byte 0, prefix bytes 1..4, then payload) so a read can never spill into
//! the next frame and collect its descriptor.

use std::io;
use std::mem::{size_of, zeroed};
use std::os::fd::{AsRawFd, BorrowedFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::net::UnixStream;
use std::ptr;
use std::time::Duration;

use serde_json::Value;
use tokio::io::unix::AsyncFd;

use crate::error::WireError;

/// Maximum JSON payload length (1 MiB).
pub const MAX_FRAME_LEN: usize = 1024 * 1024;
/// Default deadline to finish reading a partial frame after byte 0 arrives.
pub const DEFAULT_PARTIAL_FRAME_TIMEOUT: Duration = Duration::from_secs(10);
const HEADER_LEN: usize = 4;
const MAX_READ_CHUNK: usize = 65_536;
const RECV_CMSG_MAX_FDS: usize = 16;

/// Expected pipe access direction for a transfer FD.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PipeDirection {
    Read,
    Write,
}

impl PipeDirection {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Read => "read",
            Self::Write => "write",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "read" => Some(Self::Read),
            "write" => Some(Self::Write),
            _ => None,
        }
    }
}

/// One decoded control frame and the optional descriptor received on byte 0.
#[derive(Debug)]
pub struct RawFrame {
    pub value: Value,
    pub fd: Option<OwnedFd>,
}

/// Properly aligned stack buffer for `cmsghdr` ancillary data.
#[repr(C)]
struct AlignedCmsgBuf<const N: usize> {
    _align: [libc::cmsghdr; 0],
    bytes: [u8; N],
}

impl<const N: usize> AlignedCmsgBuf<N> {
    fn new() -> Self {
        Self {
            _align: [],
            bytes: [0u8; N],
        }
    }
}

/// Encode a JSON object into its 4-byte length-prefixed wire bytes.
pub fn encode_frame(value: &Value) -> Result<Vec<u8>, WireError> {
    if !value.is_object() {
        return Err(WireError::NotJsonObject);
    }
    let json_bytes =
        serde_json::to_vec(value).map_err(|e| WireError::InvalidJson(e.to_string()))?;
    if json_bytes.is_empty() || json_bytes.len() > MAX_FRAME_LEN {
        return Err(WireError::InvalidFrameLength(json_bytes.len()));
    }
    let mut buf = Vec::with_capacity(HEADER_LEN + json_bytes.len());
    buf.extend_from_slice(&(json_bytes.len() as u32).to_be_bytes());
    buf.extend_from_slice(&json_bytes);
    Ok(buf)
}

/// Send one control frame with an optional `SCM_RIGHTS` FD on byte 0.
///
/// Ownership of `fd` transfers to this function: it is closed immediately once
/// byte 0 is accepted by `sendmsg`, or closed on error/cancellation before that.
pub async fn send_frame(
    sock: &AsyncFd<UnixStream>,
    value: &Value,
    fd: Option<OwnedFd>,
    deadline: Option<Duration>,
) -> Result<(), WireError> {
    let encoded = encode_frame(value)?;
    let fut = send_raw_frame(sock, &encoded, fd);
    match deadline {
        Some(limit) => tokio::time::timeout(limit, fut)
            .await
            .map_err(|_| WireError::WriteTimeout)?,
        None => fut.await,
    }
}

/// Send already-encoded frame bytes (`[4-byte BE len][payload]`), optionally
/// attaching one FD to byte 0.
pub async fn send_raw_frame(
    sock: &AsyncFd<UnixStream>,
    bytes: &[u8],
    mut fd: Option<OwnedFd>,
) -> Result<(), WireError> {
    if bytes.is_empty() {
        return Err(WireError::InvalidFrameLength(0));
    }
    let mut offset = 0usize;

    if let Some(ref owned_fd) = fd {
        let raw_fd = owned_fd.as_raw_fd();
        loop {
            let mut guard = sock.writable().await?;
            match send_byte0_with_fd(sock.as_raw_fd(), &bytes[..1], raw_fd) {
                Ok(1) => {
                    // Byte 0 accepted with SCM_RIGHTS: close sender's copy immediately.
                    drop(fd.take());
                    offset = 1;
                    break;
                }
                Ok(_) => return Err(WireError::WriteZero),
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    guard.clear_ready();
                    continue;
                }
                Err(e) => return Err(WireError::from(e)),
            }
        }
    }

    while offset < bytes.len() {
        let mut guard = sock.writable().await?;
        match send_plain(sock.as_raw_fd(), &bytes[offset..]) {
            Ok(0) => return Err(WireError::WriteZero),
            Ok(n) => offset += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                guard.clear_ready();
                continue;
            }
            Err(e) => return Err(WireError::from(e)),
        }
    }

    Ok(())
}

fn send_byte0_with_fd(sock_fd: RawFd, byte0: &[u8], fd_to_send: RawFd) -> io::Result<usize> {
    debug_assert_eq!(byte0.len(), 1);
    let cmsg_space = unsafe { libc::CMSG_SPACE(size_of::<RawFd>() as u32) as usize };
    let mut cmsg_buf = AlignedCmsgBuf::<64>::new();
    assert!(cmsg_space <= cmsg_buf.bytes.len());

    let mut iov = libc::iovec {
        iov_base: byte0.as_ptr() as *mut libc::c_void,
        iov_len: 1,
    };
    let mut msg: libc::msghdr = unsafe { zeroed() };
    msg.msg_iov = &mut iov;
    msg.msg_iovlen = 1;
    msg.msg_control = cmsg_buf.bytes.as_mut_ptr().cast();
    msg.msg_controllen = cmsg_space as _;

    unsafe {
        let cmsg = libc::CMSG_FIRSTHDR(&msg);
        assert!(!cmsg.is_null());
        (*cmsg).cmsg_level = libc::SOL_SOCKET;
        (*cmsg).cmsg_type = libc::SCM_RIGHTS;
        (*cmsg).cmsg_len = libc::CMSG_LEN(size_of::<RawFd>() as u32) as _;
        ptr::write_unaligned(libc::CMSG_DATA(cmsg).cast::<RawFd>(), fd_to_send);
    }

    let n = unsafe { libc::sendmsg(sock_fd, &msg, libc::MSG_NOSIGNAL) };
    if n < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(n as usize)
    }
}

fn send_plain(sock_fd: RawFd, buf: &[u8]) -> io::Result<usize> {
    let n = unsafe { libc::send(sock_fd, buf.as_ptr().cast(), buf.len(), libc::MSG_NOSIGNAL) };
    if n < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(n as usize)
    }
}

enum ChunkResult {
    Eof,
    Data { len: usize, fd: Option<OwnedFd> },
}

/// Receive one control frame according to Appendix D phases with the default
/// partial-frame timeout (no idle timeout while waiting for byte 0).
pub async fn recv_frame(sock: &AsyncFd<UnixStream>) -> Result<Option<RawFrame>, WireError> {
    recv_frame_with_timeout(sock, Some(DEFAULT_PARTIAL_FRAME_TIMEOUT)).await
}

/// Receive one control frame according to Appendix D phases:
///
/// 1. Byte 0 (`recvmsg(1, ..., MSG_CMSG_CLOEXEC)`), accepting 0 or 1 FD. This phase
///    never times out so idle providers can remain connected indefinitely.
/// 2. Remaining 3 header bytes, strictly 0 FDs, capped at `4 - offset`.
/// 3. Declared payload bytes (`1..=1_048_576`), strictly 0 FDs, capped at remaining length.
/// 4. Strict UTF-8 JSON object decode.
///
/// Once byte 0 arrives, phases 2–3 must complete within `partial_frame_timeout` (if set)
/// or `WireError::ReadTimeout` is returned and any byte-0 FD is closed immediately.
///
/// Returns `Ok(None)` on clean EOF before byte 0. Any error (including EOF after
/// byte 0, timeout, or cancellation) closes every FD already received.
pub async fn recv_frame_with_timeout(
    sock: &AsyncFd<UnixStream>,
    partial_frame_timeout: Option<Duration>,
) -> Result<Option<RawFrame>, WireError> {
    let mut header = [0u8; HEADER_LEN];

    // Phase 1: byte 0 (may carry at most one SCM_RIGHTS FD). No idle timeout here.
    // `held_fd` stays owned across phases 2-4 so any error, EOF, timeout, or cancellation closes it.
    let held_fd: Option<OwnedFd> = match recv_chunk_async(sock, &mut header[0..1], true).await? {
        ChunkResult::Eof => return Ok(None),
        ChunkResult::Data { len, fd } => {
            debug_assert_eq!(len, 1);
            fd
        }
    };

    let rest_fut = recv_frame_rest(sock, &mut header);
    let payload = match partial_frame_timeout {
        Some(limit) => tokio::time::timeout(limit, rest_fut)
            .await
            .map_err(|_| WireError::ReadTimeout)??,
        None => rest_fut.await?,
    };

    // Phase 4: strict UTF-8 and JSON object decode.
    let value: Value =
        serde_json::from_slice(&payload).map_err(|e| WireError::InvalidJson(e.to_string()))?;
    if !value.is_object() {
        return Err(WireError::NotJsonObject);
    }

    Ok(Some(RawFrame { value, fd: held_fd }))
}

async fn recv_frame_rest(
    sock: &AsyncFd<UnixStream>,
    header: &mut [u8; HEADER_LEN],
) -> Result<Vec<u8>, WireError> {
    // Phase 2: remaining 3 prefix bytes (strictly zero FDs).
    let mut header_pos = 1usize;
    while header_pos < HEADER_LEN {
        match recv_chunk_async(sock, &mut header[header_pos..HEADER_LEN], false).await? {
            ChunkResult::Eof => return Err(WireError::UnexpectedEof),
            ChunkResult::Data { len, fd } => {
                debug_assert!(fd.is_none());
                header_pos += len;
            }
        }
    }

    let payload_len = u32::from_be_bytes(*header) as usize;
    if payload_len == 0 || payload_len > MAX_FRAME_LEN {
        return Err(WireError::InvalidFrameLength(payload_len));
    }

    // Phase 3: exact declared payload (strictly zero FDs).
    let mut payload = vec![0u8; payload_len];
    let mut body_pos = 0usize;
    while body_pos < payload_len {
        let remaining = payload_len - body_pos;
        let cap = remaining.min(MAX_READ_CHUNK);
        match recv_chunk_async(sock, &mut payload[body_pos..body_pos + cap], false).await? {
            ChunkResult::Eof => return Err(WireError::UnexpectedEof),
            ChunkResult::Data { len, fd } => {
                debug_assert!(fd.is_none());
                body_pos += len;
            }
        }
    }

    Ok(payload)
}

async fn recv_chunk_async(
    sock: &AsyncFd<UnixStream>,
    buf: &mut [u8],
    allow_fd: bool,
) -> Result<ChunkResult, WireError> {
    loop {
        let mut guard = sock.readable().await?;
        match recv_chunk_nonblocking(sock.as_raw_fd(), buf, allow_fd) {
            Ok(outcome) => return Ok(outcome),
            Err(RecvRawErr::Io(e)) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(RecvRawErr::Io(e)) if e.kind() == io::ErrorKind::WouldBlock => {
                guard.clear_ready();
                continue;
            }
            Err(RecvRawErr::Io(e)) => return Err(WireError::from(e)),
            Err(RecvRawErr::Wire(w)) => return Err(w),
        }
    }
}

enum RecvRawErr {
    Io(io::Error),
    Wire(WireError),
}

fn recv_chunk_nonblocking(
    sock_fd: RawFd,
    buf: &mut [u8],
    allow_fd: bool,
) -> Result<ChunkResult, RecvRawErr> {
    let cmsg_space =
        unsafe { libc::CMSG_SPACE((RECV_CMSG_MAX_FDS * size_of::<RawFd>()) as u32) as usize };
    let mut cmsg_buf = AlignedCmsgBuf::<256>::new();
    assert!(cmsg_space <= cmsg_buf.bytes.len());

    let mut iov = libc::iovec {
        iov_base: buf.as_mut_ptr().cast(),
        iov_len: buf.len(),
    };
    let mut msg: libc::msghdr = unsafe { zeroed() };
    msg.msg_iov = &mut iov;
    msg.msg_iovlen = 1;
    msg.msg_control = cmsg_buf.bytes.as_mut_ptr().cast();
    msg.msg_controllen = cmsg_space as _;

    let n = unsafe { libc::recvmsg(sock_fd, &mut msg, libc::MSG_CMSG_CLOEXEC) };
    if n < 0 {
        return Err(RecvRawErr::Io(io::Error::last_os_error()));
    }
    let n = n as usize;

    // Immediately adopt every received SCM_RIGHTS FD into OwnedFd so any error path
    // closes all of them automatically without leaking.
    let mut fds: Vec<OwnedFd> = Vec::new();
    let truncated = (msg.msg_flags & libc::MSG_CTRUNC) != 0;
    let mut unexpected_ancillary = false;

    let mut cmsg = unsafe { libc::CMSG_FIRSTHDR(&msg) };
    while !cmsg.is_null() {
        let hdr = unsafe { &*cmsg };
        if hdr.cmsg_level == libc::SOL_SOCKET && hdr.cmsg_type == libc::SCM_RIGHTS {
            let header_len = unsafe { libc::CMSG_LEN(0) as usize };
            let cmsg_len = hdr.cmsg_len as usize;
            if cmsg_len < header_len {
                unexpected_ancillary = true;
            } else {
                let data_len = cmsg_len - header_len;
                let fd_size = size_of::<RawFd>();
                if data_len % fd_size != 0 {
                    unexpected_ancillary = true;
                }
                let count = data_len / fd_size;
                let data_ptr = unsafe { libc::CMSG_DATA(cmsg) };
                for i in 0..count {
                    let raw_fd =
                        unsafe { ptr::read_unaligned(data_ptr.add(i * fd_size).cast::<RawFd>()) };
                    if raw_fd >= 0 {
                        fds.push(unsafe { OwnedFd::from_raw_fd(raw_fd) });
                    } else {
                        unexpected_ancillary = true;
                    }
                }
            }
        } else {
            unexpected_ancillary = true;
        }
        cmsg = unsafe { libc::CMSG_NXTHDR(&msg, cmsg) };
    }

    if truncated {
        return Err(RecvRawErr::Wire(WireError::AncillaryTruncated));
    }
    if unexpected_ancillary {
        return Err(RecvRawErr::Wire(WireError::UnexpectedAncillary));
    }
    if n == 0 {
        if !fds.is_empty() {
            return Err(RecvRawErr::Wire(WireError::UnexpectedAncillary));
        }
        return Ok(ChunkResult::Eof);
    }
    if !allow_fd && !fds.is_empty() {
        return Err(RecvRawErr::Wire(WireError::MisplacedFd {
            count: fds.len(),
        }));
    }
    if allow_fd && fds.len() > 1 {
        return Err(RecvRawErr::Wire(WireError::ExtraFds { count: fds.len() }));
    }

    Ok(ChunkResult::Data {
        len: n,
        fd: fds.pop(),
    })
}

/// Validate that `fd` is a pipe (FIFO) whose open access mode matches `expected`.
pub fn validate_pipe_fd(fd: BorrowedFd<'_>, expected: PipeDirection) -> Result<(), WireError> {
    let mut st: libc::stat = unsafe { zeroed() };
    if unsafe { libc::fstat(fd.as_raw_fd(), &mut st) } != 0 {
        return Err(WireError::from(io::Error::last_os_error()));
    }
    if (st.st_mode & libc::S_IFMT) != libc::S_IFIFO {
        return Err(WireError::InvalidFdType);
    }
    let flags = unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_GETFL) };
    if flags < 0 {
        return Err(WireError::from(io::Error::last_os_error()));
    }
    let accmode = flags & libc::O_ACCMODE;
    if flags & libc::O_PATH != 0 {
        return Err(WireError::InvalidFdType);
    }
    let expected_mode = match expected {
        PipeDirection::Read => libc::O_RDONLY,
        PipeDirection::Write => libc::O_WRONLY,
    };
    if accmode != expected_mode {
        return Err(WireError::InvalidFdDirection {
            expected,
            actual_accmode: accmode,
        });
    }
    Ok(())
}

/// Check whether `FD_CLOEXEC` is set on `fd`.
pub fn is_cloexec(fd: BorrowedFd<'_>) -> io::Result<bool> {
    let flags = unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_GETFD) };
    if flags < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok((flags & libc::FD_CLOEXEC) != 0)
    }
}

/// Create a close-on-exec pipe pair `(read_end, write_end)`.
pub fn make_pipe() -> io::Result<(OwnedFd, OwnedFd)> {
    let mut fds = [0 as RawFd; 2];
    if unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_CLOEXEC) } != 0 {
        return Err(io::Error::last_os_error());
    }
    let read_end = unsafe { OwnedFd::from_raw_fd(fds[0]) };
    let write_end = unsafe { OwnedFd::from_raw_fd(fds[1]) };
    Ok((read_end, write_end))
}
