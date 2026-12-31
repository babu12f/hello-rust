use std::fmt::Debug;
use std::fs::{read, File, OpenOptions};
use std::io;
use std::io::{SeekFrom, Write, Seek, Read};
use std::path::{Path, PathBuf};

pub fn test() {
    let dir: &Path = "./test_data".as_ref();
    std::fs::create_dir_all(dir).unwrap();

    let data_path = dir.join("queue.log");
    let offset_path = dir.join("queue.offset");

    // Append mode: the OS guarantees every write() lands at the current
    // end-of-file, so this handle only ever grows the file — it never
    // needs to seek.
    let mut writer = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&data_path)
        .unwrap();

    // A second, separate handle for reading. We need our own handle here
    // because reading means seeking to an arbitrary byte offset, and we
    // don't want that seek to disturb the writer's append position.
    let mut reader = OpenOptions::new().read(true).open(&data_path).unwrap();

    // The offset file just remembers "how far we've already read" so a
    // restart can resume instead of re-reading from byte 0.
    let read_offset = read_offset_file(&offset_path);
    println!("writer and reader both point at: {}", data_path.display());
    println!("resuming reads from byte offset: {read_offset}");

    // let payload = "The quick brown fox jumps over a lazy dog".as_bytes();
    // let len = payload.len() as u32;
    // println!("{} :: {:?}", len, len.to_le_bytes());
    // writer.write_all(&len.to_le_bytes()).unwrap();
    // writer.write_all(payload).unwrap();
    // // writer.write_all(b"\n").unwrap();
    // writer.sync_all().unwrap();

    reader.seek(SeekFrom::Start(read_offset)).unwrap();
    let mut len_buf = [0u8; 4];
    if let Err(e) = reader.read_exact(&mut len_buf) {
        if e.kind() == io::ErrorKind::UnexpectedEof{
            println!("UnexpectedEof :: {:?}", e);
        } else {
            println!("{:?}", e)
        }
    }
    let len = u32::from_le_bytes(len_buf) as usize;
    println!("{}", len);
    
    let mut payload = vec![0u8; len];
    reader.read_exact(&mut payload).unwrap();
    let s = String::from_utf8_lossy(&payload);
    println!("{}", s);
    
    let read_offset_2 = read_offset + 4 + len as u64;
    write_offset_file(&offset_path, read_offset_2);
}

fn read_offset_file(path: &Path) -> u64 {
    match std::fs::read(path) {
        Ok(bytes) if bytes.len() == 8 => {
            let mut buf = [0u8; 8];
            buf.copy_from_slice(&bytes);
            u64::from_le_bytes(buf)
        }
        _ => 0, // no offset file yet (first run) -> start from the beginning
    }
}

fn write_offset_file(path: &Path, offset: u64) {
    let mut tmp = path.as_os_str().to_os_string();
    tmp.push(".tmp");
    let tmp_path = PathBuf::from(tmp);

    {
        let mut f = File::create(&tmp_path).unwrap();
        f.write_all(&offset.to_le_bytes()).unwrap();
        f.sync_all().unwrap();
    }
    std::fs::rename(&tmp_path, path).unwrap();
}

