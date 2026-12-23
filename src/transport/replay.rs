use super::AsyncTransport;
use crate::protocol::packet::Packet;
use async_trait::async_trait;
use std::collections::{HashMap, VecDeque};
use std::io::Result;
use std::sync::{Arc, Mutex};
use tokio::sync::Notify;

#[derive(Clone)]
pub struct ReplayTransport {
    // Queue of raw bytes waiting to be read by the host
    read_queue: Arc<Mutex<VecDeque<u8>>>,
    // Log of raw bytes written by the host
    written_data: Arc<Mutex<Vec<u8>>>,
    // Automatic responses: Command ID -> Queue of response bytes
    responses: Arc<Mutex<HashMap<u16, VecDeque<Vec<u8>>>>>,
    // Notify waiters when new data is enqueued for reading
    notify: Arc<Notify>,
    // When true, read() returns BrokenPipe immediately
    poisoned: Arc<Mutex<bool>>,
    // Optional stateful responder, asked before the registered responses
    handler: Arc<Mutex<Option<Handler>>>,
    // Responses that are never used up (after the queued ones)
    persistent: Arc<Mutex<HashMap<u16, Vec<u8>>>>,
    // When true, async (0x53xx) commands get no response at all: a radio chip
    // that hung behind a USB chip still answering the sync ones
    async_silent: Arc<Mutex<bool>>,
}

/// Answers a packet the host wrote with bytes to read back, or `None` to fall
/// back to the registered responses.
pub type Handler = Box<dyn FnMut(&Packet) -> Option<Vec<u8>> + Send>;

impl Default for ReplayTransport {
    fn default() -> Self {
        Self::new()
    }
}

impl ReplayTransport {
    pub fn new() -> Self {
        Self {
            read_queue: Arc::new(Mutex::new(VecDeque::new())),
            written_data: Arc::new(Mutex::new(Vec::new())),
            responses: Arc::new(Mutex::new(HashMap::new())),
            notify: Arc::new(Notify::new()),
            poisoned: Arc::new(Mutex::new(false)),
            handler: Arc::new(Mutex::new(None)),
            persistent: Arc::new(Mutex::new(HashMap::new())),
            async_silent: Arc::new(Mutex::new(false)),
        }
    }

    /// Installs a stateful responder (e.g. an emulated gateway).
    pub fn set_handler(&self, handler: Handler) {
        *self.handler.lock().unwrap() = Some(handler);
    }

    /// Poison the transport so that all future reads return BrokenPipe.
    pub fn disconnect(&self) {
        *self.poisoned.lock().unwrap() = true;
        self.notify.notify_waiters();
    }

    /// Register an automatic response for a specific command ID.
    /// Answer `cmd` with `resp` every time, once its queued responses are used up.
    pub fn register_persistent_response(&self, cmd: u16, resp: Vec<u8>) {
        self.persistent.lock().unwrap().insert(cmd, resp);
    }

    /// Stop (or resume) answering async (0x53xx) commands.
    pub fn set_async_silent(&self, silent: bool) {
        *self.async_silent.lock().unwrap() = silent;
    }

    pub fn register_response(&self, cmd: u16, resp: Vec<u8>) {
        if let Ok(mut resps) = self.responses.lock() {
            resps.entry(cmd).or_insert_with(VecDeque::new).push_back(resp);
        }
    }

    /// Add data to the queue for the host to read.
    pub fn enqueue_read(&self, data: &[u8]) {
        let mut queue = self.read_queue.lock().unwrap();
        queue.extend(data.iter().copied());
        drop(queue);
        // Wake any blocked reader
        self.notify.notify_waiters();
    }

    /// Retrieve all bytes written by the host.
    pub fn get_written(&self) -> Vec<u8> {
        let written = self.written_data.lock().unwrap();
        written.clone()
    }

    /// Clear the history of written bytes.
    pub fn clear_written(&self) {
        let mut written = self.written_data.lock().unwrap();
        written.clear();
    }

    /// Checks if there is still unread data in the read queue.
    pub fn has_unread(&self) -> bool {
        let queue = self.read_queue.lock().unwrap();
        !queue.is_empty()
    }

    /// Number of live clones of this transport handle.
    pub fn clone_count(&self) -> usize {
        Arc::strong_count(&self.read_queue)
    }
}

#[async_trait]
impl AsyncTransport for ReplayTransport {
    async fn read(&mut self, buf: &mut [u8]) -> Result<usize> {
        loop {
            {
                let poisoned = self.poisoned.lock().unwrap();
                if *poisoned {
                    return Err(std::io::Error::new(std::io::ErrorKind::BrokenPipe, "Transport disconnected"));
                }
            }
            {
                let mut queue = self.read_queue.lock().unwrap();
                if !queue.is_empty() {
                    let to_read = std::cmp::min(buf.len(), queue.len());
                    for (dst, byte) in buf.iter_mut().zip(queue.drain(..to_read)) {
                        *dst = byte;
                    }
                    if to_read > 0 && tracing::enabled!(tracing::Level::TRACE) {
                        let hex_str =
                            buf[..to_read].iter().map(|b| format!("{:02X}", b)).collect::<Vec<String>>().join(",");
                        tracing::trace!("WIRE READ (MOCK) ({} bytes): [{}]", to_read, hex_str);
                    }
                    return Ok(to_read);
                }
            }
            // Queue is empty — block until enqueue_read() or write() adds data
            self.notify.notified().await;
        }
    }

    async fn write(&mut self, buf: &[u8]) -> Result<()> {
        if tracing::enabled!(tracing::Level::TRACE) {
            let hex_str = buf.iter().map(|b| format!("{:02X}", b)).collect::<Vec<String>>().join(",");
            tracing::trace!("WIRE WRITE (MOCK) ({} bytes): [{}]", buf.len(), hex_str);
        }
        {
            let mut written = self.written_data.lock().unwrap();
            written.extend_from_slice(buf);
        }

        // Try to parse packet and trigger automatic response
        if let Ok((pkt, _)) = Packet::parse(buf) {
            let cmd = pkt.cmd();
            if cmd >> 8 == 0x53 && *self.async_silent.lock().unwrap() {
                return Ok(());
            }
            let mut resp_to_enqueue = self.handler.lock().unwrap().as_mut().and_then(|h| h(&pkt));
            if resp_to_enqueue.is_none()
                && let Ok(mut resps) = self.responses.lock()
                && let Some(queue) = resps.get_mut(&cmd)
            {
                resp_to_enqueue = queue.pop_front();
            }
            if resp_to_enqueue.is_none() {
                resp_to_enqueue = self.persistent.lock().unwrap().get(&cmd).cloned();
            }
            if let Some(resp) = resp_to_enqueue {
                self.enqueue_read(&resp);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_replay_transport_read_write() {
        let mut transport = ReplayTransport::new();
        transport.enqueue_read(&[1, 2, 3, 4]);

        let mut buf = [0u8; 10];
        let bytes_read = transport.read(&mut buf).await.unwrap();
        assert_eq!(bytes_read, 4);
        assert_eq!(&buf[..4], &[1, 2, 3, 4]);

        transport.write(&[5, 6, 7]).await.unwrap();
        assert_eq!(transport.get_written(), vec![5, 6, 7]);
    }
}
