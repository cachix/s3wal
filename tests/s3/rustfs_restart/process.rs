use std::{
    env, fs,
    io::{Read, Write},
    path::PathBuf,
    process::{Child, Command, Stdio},
    time::Duration,
};

use super::RustFs;

pub(super) const WORKER: &str = "S3WAL_RUSTFS_WORKER";

// Each child has its own directory and a current-thread runtime. Block
// the whole process here, including other PUTs waiting for their replies.
pub(super) fn pause(event: &str, value: &str) {
    fs::write("pending", value).unwrap();
    fs::rename("pending", event).unwrap();
    std::io::stdin().read_exact(&mut [0]).unwrap();
}

pub(super) struct Process<P> {
    child: Child,
    pub(super) dir: PathBuf,
    pub(super) plan: P,
}

impl<P: serde::Serialize + std::fmt::Debug> Process<P> {
    pub(super) fn spawn(server: &RustFs, test: &str, name: &str, plan: P) -> Self {
        let dir = server.work.path().join(name);
        fs::create_dir(&dir).unwrap();
        let child = Command::new(env::current_exe().unwrap())
            .args(["--exact", test, "--ignored", "--nocapture"])
            .current_dir(&dir)
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .env(WORKER, serde_json::to_string(&plan).unwrap())
            .env("S3WAL_PRIVATE_SECRET", &server.secret)
            .spawn()
            .unwrap();
        Self { child, dir, plan }
    }

    pub(super) async fn wait_for(&mut self, event: &str) {
        while !self.dir.join(event).exists() {
            assert!(
                self.child.try_wait().unwrap().is_none(),
                "missed {event}: {:?}",
                self.plan
            );
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    }

    pub(super) fn resume(&mut self) {
        self.child.stdin.as_mut().unwrap().write_all(&[1]).unwrap();
    }

    pub(super) async fn finish(&mut self) {
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                assert!(status.success(), "{status}: {:?}", self.plan);
                return;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    }

    pub(super) fn kill(&mut self) {
        self.child.kill().unwrap();
        assert!(!self.child.wait().unwrap().success());
    }
}

impl<P> Drop for Process<P> {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}
