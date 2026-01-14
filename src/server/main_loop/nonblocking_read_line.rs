use std::io;

pub(super) fn non_blocking_read_line<R: io::Read>(
    reader: &mut R,
    buf: &mut Vec<u8>,
) -> io::Result<Vec<u8>> {
    if !buf.is_empty() {
        let sz = buf.len();
        let nl = buf.iter().position(|&b| b == b'\n').unwrap_or(sz);
        if nl < sz {
            let line = buf[0..=nl].to_vec();
            if nl < sz - 1 {
                buf.rotate_left(nl + 1);
                buf.resize(buf.len() - nl - 1, 0);
            } else {
                buf.clear();
            }
            return Ok(line);
        } else if nl == buf.capacity() {
            let line = buf.clone();
            buf.clear();
            return Ok(line);
        }
    }

    let sz = buf.len();
    buf.resize(buf.capacity(), 0);
    loop {
        match reader.read(&mut buf[sz..]) {
            Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
            Ok(size) => {
                buf.resize(sz + size, 0);
                return Ok(non_blocking_read_line(reader, buf)?);
            }
            Err(ref e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => {
                if e.kind() == io::ErrorKind::WouldBlock {
                    buf.resize(sz, 0);
                }
                return Err(e);
            }
        }
    }
}
