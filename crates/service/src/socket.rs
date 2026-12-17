//! Enforce a wall-clock deadline even when every individual read succeeds.
//! The timer wraps the TCP stream underneath rustls so partial TLS records and
//! handshakes are covered too.
use std::{
    cell::Cell,
    io::{self, Read, Write},
    net::TcpStream,
    time::{Duration, Instant},
};

pub struct Socket {
    socket: TcpStream,
    timeout: Duration,
    deadline: Cell<Instant>,
}

impl Socket {
    pub fn new(socket: TcpStream, timeout: Duration) -> Self {
        Self {
            socket,
            timeout,
            deadline: Cell::new(Instant::now() + timeout),
        }
    }
    pub fn begin_io(&self) {
        self.deadline.set(Instant::now() + self.timeout);
    }
    fn remaining(&self) -> io::Result<Duration> {
        let time = self
            .deadline
            .get()
            .saturating_duration_since(Instant::now());
        if time.is_zero() {
            return Err(io::ErrorKind::TimedOut.into());
        }
        Ok(time)
    }
}
impl Read for &Socket {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.socket.set_read_timeout(Some(self.remaining()?))?;
        (&self.socket).read(buf)
    }
}
impl Write for &Socket {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.socket.set_write_timeout(Some(self.remaining()?))?;
        (&self.socket).write(buf)
    }
    fn flush(&mut self) -> io::Result<()> {
        (&self.socket).flush()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn pending_bytes_do_not_extend_a_deadline() -> io::Result<()> {
        let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
        let mut client = TcpStream::connect(listener.local_addr()?)?;
        let socket = Socket::new(listener.accept()?.0, Duration::from_secs(2));
        client.write_all(b"ab")?;
        let mut one = [0u8];
        (&socket).read_exact(&mut one)?;
        assert_eq!(one, [b'a']);
        socket.deadline.set(Instant::now());
        assert_eq!(
            (&socket).read_exact(&mut one).unwrap_err().kind(),
            io::ErrorKind::TimedOut
        );
        socket.begin_io();
        (&socket).read_exact(&mut one)?;
        assert_eq!(one, [b'b']);
        Ok(())
    }
}
