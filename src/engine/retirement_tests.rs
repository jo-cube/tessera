use super::*;

#[test]
fn retirement_sweeps_are_bounded_and_retained_totals_filter_dead_sources() {
    let engine = Engine::in_memory(Options {
        ..Options::default()
    })
    .unwrap();
    let source = || {
        let mut table = Memtable::new(1024, None);
        table.put(b"key", 1, b"v").unwrap();
        let frozen = table.freeze();
        frozen.retire();
        frozen
    };
    let mut sources: Vec<_> = (0..96).map(|_| source()).collect();
    let mut state = engine.core.write_shared();
    for table in &sources {
        state.retire(table.retained_credit());
    }
    assert_eq!(state.retained().sources, 96);
    sources.drain(..64);
    assert_eq!(state.retained().sources, 32);
    assert_eq!(state.retained().bytes, 32 * sources[0].memory().charged);
    let dead = || source().retained_credit();
    let before = state.retired.len();
    state.retire(dead());
    assert!(before - state.retired.len() <= 8);
    for _ in 0..24 {
        state.retire(dead());
    }
    assert_eq!(state.retired.len(), 32);
    assert_eq!(state.retained().sources, 32);
}
