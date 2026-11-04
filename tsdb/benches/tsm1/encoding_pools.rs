use criterion::{
    BatchSize, BenchmarkGroup, BenchmarkId, Criterion, criterion_group, criterion_main,
    measurement::WallTime,
};
use rand::{Rng, RngCore, SeedableRng, rngs::StdRng};
use tsdb::engine::data_encoding::{
    encoding_pools::*,
    encoding_values::{IntegerValues, tests::make_integer_values},
    float::{FloatDecoder, FloatEncoder},
    timestamp::{TimeDecoder, TimeEncoder},
};

// 177.59 ns
fn bench_float_encoding_pool(c: &mut Criterion) {
    // fill encoder pools first.
    for i in 0..num_cpus::get() {
        TIME_ENCODER_POOLS.put(TimeEncoder::new(1024));
        FLOAT_ENCODER_POOLS.put(FloatEncoder::new());
    }
    c.bench_function("bench_float_encoding_pool", |b| {
        b.iter(|| {
            let mut tenc = TIME_ENCODER_POOLS.get(1024);
            let mut venc = FLOAT_ENCODER_POOLS.get(1024);

            TIME_ENCODER_POOLS.put(tenc);
            FLOAT_ENCODER_POOLS.put(venc);
        })
    });
}

// 324.94 ns
// 83.475 ns  // without put
fn bench_float_decoding_pool(c: &mut Criterion) {
    // fill decoder pools first.
    for i in 0..num_cpus::get() {
        TIME_DECODER_POOLS.put(TimeDecoder::new());
        FLOAT_DECODER_POOLS.put(FloatDecoder::new());
    }

    c.bench_function("bench_float_decoding_pool", |b| {
        b.iter(|| {
            let mut tdec = TIME_DECODER_POOLS.get(1024);
            let mut vdec = FLOAT_DECODER_POOLS.get(1024);
            TIME_DECODER_POOLS.put(tdec);
            FLOAT_DECODER_POOLS.put(vdec);
        })
    });
}

// 319.83 ns
fn bench_float_encoder(c: &mut Criterion) {
    c.bench_function("bench_float_encoder", |b| {
        b.iter(|| {
            let mut tenc = TimeEncoder::new(1024);
            let mut venc = FloatEncoder::new();
        })
    });
}

// 0.0000 ps
fn bench_float_decoder(c: &mut Criterion) {
    c.bench_function("bench_float_decoder", |b| {
        b.iter(|| {
            let mut tenc = TimeDecoder::new();
            let mut venc = FloatDecoder::new();
        })
    });
}

criterion_group!(
    benches,
    bench_float_encoding_pool,
    bench_float_decoding_pool,
    bench_float_encoder,
    bench_float_decoder,
);
criterion_main!(benches);
