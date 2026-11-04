// End-to-end demo of the metadata-retrieval interfaces (DataFusion-oriented).
//
// Opens a shard under a data directory (default: $HOME/.cache/reefsdb-meta-test),
// writes a few points across two measurements, then exercises every metadata
// API: measurement listing, Arrow schema, field/dimension sets, tag keys/values,
// series keys, predicate pushdown, and the Store/catalog layer.
//
// Run with:  cargo run -p tsdb --example metadata_demo [data_dir]

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;

use common_util::time;
use models::{Fields, RawVal, Tags};
use ql::ir::{ConditionalExpression, Expr, Literal, VarRef, VarRefDataType};
use tsdb::db::Store;
use tsdb::engine::EngineOptions;
use tsdb::series_file::SeriesFile;
use tsdb::shard::Shard;

fn to_str(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

fn strs(items: &[Vec<u8>]) -> Vec<String> {
    items.iter().map(|b| to_str(b)).collect()
}

fn point(
    name: &str,
    tags: &[(&str, &str)],
    fields: Vec<(&str, RawVal)>,
    ts: i64,
) -> models::points::Point {
    let tag_map: HashMap<Vec<u8>, Vec<u8>> = tags
        .iter()
        .map(|(k, v)| (k.as_bytes().to_vec(), v.as_bytes().to_vec()))
        .collect();
    let field_map: HashMap<String, RawVal> = fields
        .into_iter()
        .map(|(k, v)| (k.to_string(), v))
        .collect();
    models::points::must_new_point(
        name.to_string(),
        Tags::from(tag_map),
        Fields(field_map),
        time::Time::from_timestamp(ts, 0),
    )
}

fn tag_eq(key: &str, value: &str) -> Option<Box<ConditionalExpression>> {
    let lhs = ConditionalExpression::Expr(Box::new(Expr::VarRef(VarRef {
        name: key.to_string(),
        data_type: Some(VarRefDataType::Tag),
    })));
    let rhs =
        ConditionalExpression::Expr(Box::new(Expr::Literal(Literal::String(value.to_string()))));
    Some(Box::new(lhs.eq(rhs)))
}

fn main() {
    let base = std::env::args()
        .nth(1)
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            let home = std::env::var("HOME").unwrap_or_else(|_| ".".to_string());
            PathBuf::from(home).join(".cache/reefsdb-meta-test")
        });

    // Fresh data dir each run.
    let _ = std::fs::remove_dir_all(&base);
    std::fs::create_dir_all(&base).unwrap();
    println!("== data dir: {} ==\n", base.display());

    // --- open a shard ---
    let mut sfile = SeriesFile::new(base.join("_series"));
    sfile.open().unwrap();
    let sfile = Arc::new(sfile);

    let mut opt = EngineOptions::default();
    opt.config.wal_dir = base.join("wal").to_str().unwrap().to_string();

    let shard = Arc::new(
        Shard::new(
            1,
            base.join("data/mydb/autogen/1"),
            base.join("wal"),
            base.join("vlog"),
            base.join("vlog_index_wal"),
            Arc::clone(&sfile),
            opt,
        )
        .unwrap(),
    );
    shard.open().unwrap();

    // --- write points: cpu (2 series) + mem (1 series) ---
    let mut pts = vec![
        point(
            "cpu",
            &[("host", "a"), ("region", "east")],
            vec![("usage", RawVal::F64(1.0)), ("count", RawVal::I64(2))],
            100,
        ),
        point(
            "cpu",
            &[("host", "b"), ("region", "west")],
            vec![("usage", RawVal::F64(2.0))],
            101,
        ),
        point(
            "mem",
            &[("host", "a")],
            vec![("used", RawVal::I64(10))],
            102,
        ),
    ];
    shard.write_points(&mut pts).unwrap();
    println!("wrote {} points; series_n = {}\n", 3, shard.series_n());

    // --- 1. SHOW MEASUREMENTS ---
    println!(
        "measurement_names: {:?}",
        strs(&shard.measurement_names().unwrap())
    );

    // --- 2. Arrow schema (DataFusion TableProvider::schema) ---
    println!("\narrow_schema(cpu):");
    for f in shard.arrow_schema(b"cpu").unwrap().fields() {
        println!(
            "  {:<8} {:?} (nullable={})",
            f.name(),
            f.data_type(),
            f.is_nullable()
        );
    }

    // --- 3. field_dimensions (fields + tag dimensions) ---
    let (fields, dims) = shard.field_dimensions(&[b"cpu"]).unwrap();
    let mut fs: Vec<_> = fields.iter().map(|(k, v)| format!("{}:{}", k, v)).collect();
    fs.sort();
    let mut ds: Vec<_> = dims.iter().cloned().collect();
    ds.sort();
    println!(
        "\nfield_dimensions(cpu): fields={:?} dimensions={:?}",
        fs, ds
    );

    // --- 4. SHOW TAG KEYS / TAG VALUES ---
    println!("\ntag_keys(cpu): {:?}", shard.tag_keys(b"cpu").unwrap());
    println!(
        "tag_values(cpu, [host,region]): {:?}",
        shard.tag_values(b"cpu", &["host", "region"]).unwrap()
    );

    // --- 5. SHOW SERIES ---
    println!(
        "\nmeasurement_series_keys(cpu): {:?}",
        strs(&shard.measurement_series_keys(b"cpu").unwrap())
    );

    // --- 6. predicate pushdown ---
    let p = tag_eq("host", "a");
    println!(
        "\nseries_keys_by_expr(cpu, host='a'): {:?}",
        strs(&shard.series_keys_by_expr(b"cpu", &p).unwrap())
    );
    println!(
        "measurement_names_by_predicate(host='a'): {:?}",
        strs(&shard.measurement_names_by_predicate(&p).unwrap())
    );
    let pr = tag_eq("region", "east");
    println!(
        "series_keys_by_expr(cpu, region='east'): {:?}",
        strs(&shard.series_keys_by_expr(b"cpu", &pr).unwrap())
    );

    // --- 7. Store / catalog layer (DataFusion CatalogProvider basis) ---
    let store = Store::new();
    store.add_shard(Arc::clone(&shard));
    let db = shard.database().to_string();
    println!("\n== Store ==");
    println!("databases: {:?}", store.databases());
    println!(
        "measurement_names({:?}): {:?}",
        db,
        strs(&store.measurement_names(&db, &None).unwrap())
    );
    println!(
        "measurement_names({:?}, WHERE host='a'): {:?}",
        db,
        strs(&store.measurement_names(&db, &tag_eq("host", "a")).unwrap())
    );
    println!(
        "series_cardinality({:?}): {}",
        db,
        store.series_cardinality(&db).unwrap()
    );
    println!(
        "measurement_cardinality({:?}): {}",
        db,
        store.measurement_cardinality(&db).unwrap()
    );

    println!("\nOK");
}
