use std::io;

pub(super) fn non_blocking_write<W: io::Write>(
    writer: &mut W,
    buf: &mut Vec<u8>,
    mut line: &[u8],
) -> io::Result<()> {
    while !buf.is_empty() || !line.is_empty() {
        let n = (buf.capacity() - buf.len()).min(line.len());
        buf.extend_from_slice(&line[..n]);
        line = &line[n..];
        match writer.write(buf) {
            Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
            Ok(size) => {
                if size == buf.len() {
                    buf.clear();
                } else {
                    buf.rotate_left(size);
                    buf.resize(buf.len() - size, 0);
                }
            }
            Err(ref e) if e.kind() == io::ErrorKind::WouldBlock && !line.is_empty() => {
                return Err(io::Error::new(
                    io::ErrorKind::Other,
                    "The write buffer is full",
                ));
            }
            Err(ref e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }

    Ok(())
}
