use crate::common::{Gauge, World};
use futures_util::future::join_all;
use serde_json::Value;
use std::time::Duration;
use tresle_worker::DynamicTask;

fn tracked(w: &World, name: &str, gauge: &Gauge) -> DynamicTask<Value, ()> {
    let gauge = gauge.clone();
    w.task(name, move |_: Value, _| {
        let guard = gauge.enter();
        async move {
            tokio::time::sleep(Duration::from_millis(150)).await;
            drop(guard);
            Ok(())
        }
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn each_task_registration_sets_its_own_limit() {
    let w = World::new().await;
    let (limited_gauge, open_gauge) = (Gauge::default(), Gauge::default());
    let limited = tracked(&w, "limited", &limited_gauge);
    let open = tracked(&w, "open", &open_gauge);
    w.worker([
        limited.clone().registration(1),
        open.clone().registration(3),
    ])
    .await;

    let mut runs = Vec::new();
    for _ in 0..6 {
        runs.push(w.trigger(&limited, Value::Null).await);
        runs.push(w.trigger(&open, Value::Null).await);
    }
    join_all(runs.iter().map(|run| run.result(0))).await;

    assert_eq!(limited_gauge.max(), 1);
    assert_eq!(open_gauge.max(), 3);
}
