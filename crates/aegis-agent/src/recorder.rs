use crate::policy::Policy;
use aegis_core::protocol::EventRecord;
use axum::{extract::State, Json};
use serde_json::{json, Value};
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::net::UdpSocket;

const CAPACITY: usize = 5000;
pub type Shared = Arc<Mutex<Ring>>;
#[derive(Default)]
pub struct Ring {
    events: VecDeque<EventRecord>,
    rejected: u64,
    evicted: u64,
    sampled_out: u64,
}
impl Ring {
    fn record(&mut self, policy: &mut Policy, bytes: &[u8]) -> anyhow::Result<()> {
        let Some([kind @ 0..=2, seq, wait]) = serde_json::from_slice::<[u64; 3]>(bytes).ok() else {
            self.rejected += 1;
            return Ok(());
        };
        if !policy.keep([kind, seq, wait])? {
            self.sampled_out += 1;
            return Ok(());
        }
        if self.events.len() == CAPACITY {
            self.events.pop_front();
            self.evicted += 1;
        }
        self.events.push_back(EventRecord {
            kind: ["app.start", "app.increment", "app.abort"][kind as usize].to_owned(),
            detail: format!("counter={seq} lock_wait_us={wait}"),
            timestamp_ns: SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos() as u64,
        });
        Ok(())
    }
}
pub async fn listen(socket: UdpSocket, state: Shared) -> anyhow::Result<()> {
    let mut policy = Policy::new()?;
    let mut buf = [0; 129];
    loop {
        let size = socket.recv(&mut buf).await?;
        let mut ring = state.lock().unwrap();
        if size == buf.len() {
            ring.rejected += 1;
            continue;
        }
        ring.record(&mut policy, &buf[..size])?;
    }
}
pub async fn events(State(s): State<Shared>) -> Json<Vec<EventRecord>> {
    Json(s.lock().unwrap().events.iter().cloned().collect())
}
pub async fn stats(State(s): State<Shared>) -> Json<Value> {
    let r = s.lock().unwrap();
    Json(
        json!({"policy":if cfg!(feature="bpftime"){"bpftime"}else{"rust"},"retained":r.events.len(),"evicted":r.evicted,"sampled_out":r.sampled_out,"rejected":r.rejected}),
    )
}

#[test]
fn ring_is_bounded_and_rejects_unrecognized_events() {
    let mut ring = Ring::default();
    let mut policy = Policy::new().unwrap();
    for b in [b"[]".as_slice(), b"[99,0,0]", b"[0,0,-1]"] {
        ring.record(&mut policy, b).unwrap();
    }
    ring.record(&mut policy, b"[1,1,12]").unwrap();
    for n in 0..=CAPACITY {
        ring.record(&mut policy, format!("[2,{n},0]").as_bytes())
            .unwrap();
    }
    assert_eq!((ring.rejected, ring.sampled_out, ring.evicted), (3, 1, 1));
    assert_eq!(ring.events.len(), CAPACITY);
    assert_eq!(ring.events[0].detail, "counter=1 lock_wait_us=0");
}
