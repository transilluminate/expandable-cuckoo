use criterion::{black_box, criterion_group, criterion_main, Criterion};
use cuckoofilter::CuckooFilter;
use expandable_cuckoo_filter::ExpandableCuckooFilter;
use std::collections::hash_map::DefaultHasher;

fn bench_cuckoo(c: &mut Criterion) {
    let mut group = c.benchmark_group("Cuckoo Comparison");
    let capacity = 10000;
    let items: Vec<String> = (0..1000).map(|i| i.to_string()).collect();

    // 1. Raw CuckooFilter
    group.bench_function("Raw CuckooFilter::contains", |b| {
        let mut filter = CuckooFilter::<DefaultHasher>::with_capacity(capacity);
        for item in &items {
            filter.add(item).unwrap();
        }
        b.iter(|| {
            for item in &items {
                black_box(filter.contains(item));
            }
        })
    });

    // 2. ExpandableCuckooFilter
    group.bench_function("ExpandableCuckooFilter::contains", |b| {
        let filter = ExpandableCuckooFilter::new("bench-node", capacity);
        for item in &items {
            filter.insert(item);
        }
        b.iter(|| {
            for item in &items {
                black_box(filter.contains(item));
            }
        })
    });

    group.finish();
}

criterion_group!(benches, bench_cuckoo);
criterion_main!(benches);
