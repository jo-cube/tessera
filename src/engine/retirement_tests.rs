use super::*;

#[test]
fn retirement_sweeps_are_bounded_and_retained_totals_filter_dead_sources() {
    let engine = Engine::in_memory(Options {
        background_compaction: None,
        ..Options::default()
    })
    .unwrap();
    let mut sources: Vec<Arc<dyn Send + Sync>> = (0..96)
        .map(|_| Arc::new(()) as Arc<dyn Send + Sync>)
        .collect();
    let mut state = engine.core.write_shared();
    for source in &sources {
        state.retire(Retired::Run {
            source: Arc::downgrade(source),
            bytes: 7,
            held_bytes: 3,
        });
    }
    assert_eq!(state.retained().sources, 96);
    sources.drain(..64);
    assert_eq!(state.retained().sources, 32);
    assert_eq!(state.retained().bytes, 320);
    let dead = {
        let source: Arc<dyn Send + Sync> = Arc::new(());
        Arc::downgrade(&source)
    };
    let before = state.retired.len();
    state.retire(Retired::Run {
        source: dead.clone(),
        bytes: 0,
        held_bytes: 0,
    });
    assert!(before - state.retired.len() <= 8);
    for _ in 0..24 {
        state.retire(Retired::Run {
            source: dead.clone(),
            bytes: 0,
            held_bytes: 0,
        });
    }
    assert_eq!(state.retired.len(), 32);
    assert_eq!(state.retained().sources, 32);
}
