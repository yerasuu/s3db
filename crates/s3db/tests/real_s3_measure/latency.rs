//! One request at a time, for objects of 1 KiB and of 1 MiB.

use crate::run::{Run, Times};
use crate::wire;
use s3db::{Backend, Cas};

pub async fn measure(run: &Run) {
    println!("\n## latency");
    for (label, size, samples) in [("1KiB", 1 << 10, 100), ("1MiB", 1 << 20, 50)] {
        let before = wire::seen();
        let mut body = vec![0u8; size];
        getrandom::fill(&mut body).unwrap();
        let file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(file.path(), &body).unwrap();

        let [mut put, mut get, mut create, mut replace] = std::array::from_fn(|_| Times::default());
        for i in 0..samples {
            let plain = run.key(&format!("latency/{label}/put-{i}"));
            put.time(run.writer.put_stream(&plain, file.path())).await;
            if let Some((read, _)) = get.time(run.reader.get(&plain)).await {
                assert!(read == body, "read something else than was written");
            }

            let key = run.key(&format!("latency/{label}/cas-{i}"));
            let created = create.time(run.writer.put_cas(&key, body.clone(), None)).await;
            assert_ne!(created, Some(Cas::Conflict), "a new key was taken");
            let Ok((_, Some(etag))) = run.reader.get(&key).await else {
                continue;
            };
            let mut next = body.clone();
            next[0] = next[0].wrapping_add(1);
            let replaced = replace.time(run.writer.put_cas(&key, next, Some(&etag))).await;
            assert_ne!(replaced, Some(Cas::Conflict), "the etag just read was refused");
        }
        println!("{label} put_stream (PUT + HEAD): {}", put.summary());
        println!("{label} get:                     {}", get.summary());
        println!("{label} conditional create:      {}", create.summary());
        println!("{label} conditional replace:     {}", replace.summary());
        println!("{label} responses: {}", wire::since(&before));
    }
}
