use std::fs::{File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

/// A durable, file-backed FIFO queue.
///
/// Writes are append-only (`queue.log`). Reads never move or delete bytes —
/// they just advance a byte offset that is persisted to `queue.offset` after
/// every successful pop, so a crash/restart resumes exactly where it left off.
pub struct Queue {
    data_path: PathBuf,
    offset_path: PathBuf,
    inner: Mutex<Inner>,
}

struct Inner {
    writer: File,
    reader: File,
    read_offset: u64,
}

impl Queue {
    pub fn open<P: AsRef<Path>>(dir: P) -> io::Result<Self> {
        let dir = dir.as_ref();
        std::fs::create_dir_all(dir)?;

        let data_path = dir.join("queue.log");
        let offset_path = dir.join("queue.offset");

        let writer = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&data_path)?;
        let reader = OpenOptions::new().read(true).open(&data_path)?;
        let read_offset = read_offset_file(&offset_path)?;

        Ok(Queue {
            data_path,
            offset_path,
            inner: Mutex::new(Inner {
                writer,
                reader,
                read_offset,
            }),
        })
    }

    /// Append a message to the end of the queue. Durable once this returns.
    pub fn push(&self, payload: &[u8]) -> io::Result<()> {
        let mut inner = self.inner.lock().unwrap();
        let len = payload.len() as u32;
        inner.writer.write_all(&len.to_le_bytes())?;
        inner.writer.write_all(payload)?;
        inner.writer.sync_all()?;
        Ok(())
    }

    /// Pop the next message, if any. Returns `Ok(None)` when the queue is
    /// caught up to the writer (nothing new to forward yet).
    pub fn pop(&self) -> io::Result<Option<Vec<u8>>> {
        let mut inner = self.inner.lock().unwrap();

        let read_offset = inner.read_offset;
        inner.reader.seek(SeekFrom::Start(read_offset))?;

        let mut len_buf = [0u8; 4];
        if let Err(e) = inner.reader.read_exact(&mut len_buf) {
            return if e.kind() == io::ErrorKind::UnexpectedEof {
                Ok(None)
            } else {
                Err(e)
            };
        }
        let len = u32::from_le_bytes(len_buf) as usize;

        let mut payload = vec![0u8; len];
        if let Err(e) = inner.reader.read_exact(&mut payload) {
            // Partial record at EOF means the writer hasn't finished this
            // append yet (or crashed mid-write) — treat as "nothing to pop".
            return if e.kind() == io::ErrorKind::UnexpectedEof {
                Ok(None)
            } else {
                Err(e)
            };
        }

        inner.read_offset += 4 + len as u64;
        write_offset_file(&self.offset_path, inner.read_offset)?;

        Ok(Some(payload))
    }

    pub fn data_path(&self) -> &Path {
        &self.data_path
    }
}

fn read_offset_file(path: &Path) -> io::Result<u64> {
    match std::fs::read(path) {
        Ok(bytes) if bytes.len() == 8 => {
            let mut buf = [0u8; 8];
            buf.copy_from_slice(&bytes);
            Ok(u64::from_le_bytes(buf))
        }
        Ok(_) => Ok(0),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(0),
        Err(e) => Err(e),
    }
}

fn write_offset_file(path: &Path, offset: u64) -> io::Result<()> {
    let mut tmp = path.as_os_str().to_os_string();
    tmp.push(".tmp");
    let tmp_path = PathBuf::from(tmp);

    {
        let mut f = File::create(&tmp_path)?;
        f.write_all(&offset.to_le_bytes())?;
        f.sync_all()?;
    }
    std::fs::rename(&tmp_path, path)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("hello_rust_queue_test_{name}"));
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    #[test]
    fn pop_on_empty_queue_returns_none() {
        let dir = temp_dir("empty");
        let q = Queue::open(&dir).unwrap();
        assert!(q.pop().unwrap().is_none());
    }

    #[test]
    fn push_then_pop_in_fifo_order() {
        let dir = temp_dir("fifo");
        let q = Queue::open(&dir).unwrap();

        q.push(b"first").unwrap();
        q.push(b"second").unwrap();

        assert_eq!(q.pop().unwrap().unwrap(), b"first");
        assert_eq!(q.pop().unwrap().unwrap(), b"second");
        assert!(q.pop().unwrap().is_none());
    }

    #[test]
    fn offset_survives_reopen() {
        let dir = temp_dir("reopen");

        {
            let q = Queue::open(&dir).unwrap();
            q.push(b"a").unwrap();
            q.push(b"b").unwrap();
            assert_eq!(q.pop().unwrap().unwrap(), b"a");
        }

        // Simulates a process restart: a fresh Queue over the same dir
        // should resume right after "a", not replay it.
        let q = Queue::open(&dir).unwrap();
        assert_eq!(q.pop().unwrap().unwrap(), b"b");
        assert!(q.pop().unwrap().is_none());
    }
}
