use super::*;
use crate::writer::guard::tests::UpdateFault;
use crate::{SearchRequest, search};
use arrow_array::{BinaryArray, Float64Array, RecordBatchIterator};
use iceberg::spec::{Datum, PrimitiveLiteral};
use parquet::file::reader::{FileReader, SerializedFileReader};
use parquet::file::statistics::Statistics;
use stac::Bbox;

fn points(items: &[(&str, &str)]) -> RecordBatch {
    let base = payload(items);
    let mut cols = base.columns().to_vec();
    let mut fields = base.schema().fields().to_vec();
    let xs: Vec<_> = items
        .iter()
        .map(|(id, _)| f64::from(id.as_bytes()[0] - b'a') * 5.)
        .collect();
    let ys: Vec<_> = xs.iter().map(|x| 12. - x).collect();
    cols[3] = Arc::new(BinaryArray::from_iter_values(xs.iter().zip(&ys).map(
        |(x, y)| {
            let mut wkb = vec![1, 1, 0, 0, 0];
            wkb.extend(x.to_le_bytes());
            wkb.extend(y.to_le_bytes());
            wkb
        },
    )));
    let bbox = StructArray::from(
        [("xmin", &xs), ("ymin", &ys), ("xmax", &xs), ("ymax", &ys)]
            .map(|(name, values)| {
                (
                    Arc::new(Field::new(name, DataType::Float64, false)),
                    Arc::new(Float64Array::from(values.clone())) as arrow_array::ArrayRef,
                )
            })
            .to_vec(),
    );
    fields.push(Arc::new(Field::new_struct(
        "bbox",
        bbox.fields().clone(),
        true,
    )));
    cols.push(Arc::new(bbox));
    RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).unwrap()
}

async fn write(writer: &ItemWriter, items: &[(&str, &str)]) -> PostResult {
    let b = points(items);
    let schema = b.schema();
    writer
        .post(RecordBatchIterator::new([Ok(b)], schema), WriteMode::Upsert)
        .await
        .unwrap()
}

async fn seed(f: &Fixture) -> (Table, Vec<(i64, HashMap<String, Row>)>) {
    let mut creation = f.creation();
    creation.schema = item_schema(points(&[]).schema_ref()).unwrap();
    f.create(creation).await;
    let writer = f.writer();
    let mut history = vec![];
    for items in [
        [("a", "1"), ("b", "2")],
        [("c", "3"), ("d", "4")],
        [("e", "5"), ("f", "6")],
    ] {
        let id = write(&writer, &items).await.snapshot_id;
        history.push((id, scan_snapshot(&reload(f).await, id).await));
    }
    (reload(f).await, history)
}

fn same(before: &HashMap<String, Row>, after: &HashMap<String, Row>) {
    assert_eq!(before.len(), after.len());
    for (k, r) in before {
        let a = &after[k];
        assert_eq!(
            (r.id, r.sequence, &r.payload),
            (a.id, a.sequence, &a.payload)
        );
    }
}

async fn searches(table: &Table, expected: &HashMap<String, Row>) {
    for (bbox, ids) in [
        (None, "abcdef"),
        (Some([-1., -15., 11., 13.]), "abc"),
        (Some([14., -14., 26., 0.]), "def"),
        (Some([6., -15., 9., 13.]), ""),
    ] {
        let mut q = SearchRequest::new();
        if let Some(b) = bbox {
            q = q.bbox(Bbox::TwoDimensional(b));
        }
        let mut result = search(table, q).await.unwrap();
        let mut found = vec![];
        while let Some(batch) = result.batches.try_next().await.unwrap() {
            for (i, id) in batch
                .column_by_name("id")
                .unwrap()
                .as_string::<i32>()
                .iter()
                .enumerate()
            {
                let id = id.unwrap();
                found.push(id.to_owned());
                assert_eq!(batch.slice(i, 1).columns(), expected[id].payload.columns());
            }
        }
        found.sort();
        assert_eq!(found.concat(), ids);
    }
}

#[tokio::test]
async fn compact_two_and_upsert() {
    let f = Fixture::new().await;
    let (base, history) = seed(&f).await;
    let (parent, before) = history.last().unwrap();
    searches(&base, before).await;
    let root = Path::new(base.metadata().location()).join("data");
    let originals = tree(&root);
    assert_eq!(originals.len(), 3);
    let recorded = Arc::new(RecordingCatalog::new(f.catalog.clone()));
    let writer = f.writer_with(recorded.clone());
    *writer.config.events.scratch.lock().unwrap() =
        Some(Box::new(|_| panic!("compaction used scratch")));
    let budget = originals.values().map(|b| b.len() as u64).min().unwrap();
    assert_eq!(writer.compact(budget).await.unwrap(), Compaction::NoPair);
    assert_eq!(tree(&root), originals);
    assert!(recorded.calls().1.is_empty());
    let Compaction::Replaced(id) = writer.compact(1 << 20).await.unwrap() else {
        panic!("expected a replacement")
    };
    assert_eq!(recorded.calls().1.len(), 1);
    let table = reload(&f).await;
    let snap = table.metadata().current_snapshot().unwrap();
    assert_eq!(table.metadata().snapshots().len(), history.len() + 1);
    assert_eq!(
        (snap.snapshot_id(), snap.parent_snapshot_id()),
        (id, Some(*parent))
    );
    assert_eq!(snap.summary().operation, Operation::Replace);
    let after = scan_snapshot(&table, id).await;
    same(before, &after);
    searches(&table, before).await;
    let mut moved = vec![];
    for (k, r) in before {
        if after[k].path != r.path {
            moved.push(k.clone());
        }
    }
    moved.sort();
    assert_eq!(moved.len(), 4);
    let output = &after[&moved[0]].path;
    assert!(moved.iter().all(|k| after[k].path == *output));
    assert!(!originals.contains_key(Path::new(output)));
    for (p, b) in &originals {
        assert_eq!(&fs::read(p).unwrap(), b);
    }
    let added = fs::metadata(output).unwrap().len();
    let removed: u64 = originals
        .iter()
        .filter(|(p, _)| {
            moved
                .iter()
                .any(|k| Path::new(&before[k].path) == p.as_path())
        })
        .map(|(_, b)| b.len() as u64)
        .sum();
    let total = originals.values().map(|b| b.len() as u64).sum::<u64>() + added - removed;
    for (key, n) in [
        ("added-records", 4),
        ("deleted-records", 4),
        ("total-records", 6),
        ("added-data-files", 1),
        ("deleted-data-files", 2),
        ("total-data-files", 2),
        ("added-files-size", added),
        ("removed-files-size", removed),
        ("total-files-size", total),
    ] {
        assert_eq!(
            snap.summary().additional_properties[key],
            n.to_string(),
            "{key}"
        );
    }
    let x0 = f64::from(moved[0].as_bytes()[0] - b'a') * 5.;
    let x1 = f64::from(moved[3].as_bytes()[0] - b'a') * 5.;
    let (y0, y1) = (12. - x1, 12. - x0);
    let schema = table.metadata().current_schema();
    let field = |name: &str| schema.field_by_name(name).unwrap().id;
    let mut checked = 0;
    for m in table
        .manifest_list_reader(snap)
        .load()
        .await
        .unwrap()
        .entries()
    {
        let manifest = table.manifest_reader().read(m).await.unwrap();
        for e in manifest
            .entries()
            .iter()
            .filter(|e| e.is_alive() && e.file_path() == output)
        {
            checked += 1;
            assert_eq!(
                e.sequence_number(),
                Some(
                    base.metadata()
                        .current_snapshot()
                        .unwrap()
                        .sequence_number()
                )
            );
            assert_eq!(e.file_sequence_number, Some(snap.sequence_number()));
            let file = e.data_file();
            for (bounds, x, y) in [(file.lower_bounds(), x0, y0), (file.upper_bounds(), x1, y1)] {
                assert_eq!(
                    bounds[&field("geometry")].literal(),
                    &PrimitiveLiteral::Binary([x.to_le_bytes(), y.to_le_bytes()].concat())
                );
                for (name, v) in [
                    ("bbox.xmin", x),
                    ("bbox.xmax", x),
                    ("bbox.ymin", y),
                    ("bbox.ymax", y),
                ] {
                    assert_eq!(bounds[&field(name)], Datum::double(v));
                }
            }
        }
    }
    assert_eq!(checked, 1);
    let parquet = SerializedFileReader::new(fs::File::open(output).unwrap()).unwrap();
    assert_eq!(parquet.metadata().num_row_groups(), 1);
    let rg = parquet.metadata().row_group(0);
    let col = |name: &str| {
        rg.columns()
            .iter()
            .find(|c| c.column_path().string() == name)
            .unwrap()
    };
    let bounds = col("geometry")
        .geo_statistics()
        .unwrap()
        .bounding_box()
        .unwrap();
    assert_eq!(
        (
            bounds.get_xmin(),
            bounds.get_ymin(),
            bounds.get_xmax(),
            bounds.get_ymax()
        ),
        (x0, y0, x1, y1)
    );
    for (name, lo, hi) in [
        ("bbox.xmin", x0, x1),
        ("bbox.xmax", x0, x1),
        ("bbox.ymin", y0, y1),
        ("bbox.ymax", y0, y1),
    ] {
        let Statistics::Double(s) = col(name).statistics().unwrap() else {
            panic!()
        };
        assert_eq!((s.min_opt(), s.max_opt()), (Some(&lo), Some(&hi)));
    }
    writer.config.events.scratch.lock().unwrap().take();
    let key = &moved[0];
    let result = write(&writer, &[(key, "changed"), ("g", "new")]).await;
    let latest = reload(&f).await;
    let seq = assert_commit(&latest, &result, Some(id), (1, 1));
    let rows = scan_snapshot(&latest, result.snapshot_id).await;
    assert_eq!(rows.len(), 7);
    assert_eq!((rows[key].id, rows[key].sequence), (before[key].id, seq));
    assert_eq!(rows["g"].sequence, seq);
    assert!(before.values().all(|r| r.id != rows["g"].id));
    for (k, r) in before {
        if k != key {
            assert_eq!(
                (&rows[k].payload, rows[k].id, rows[k].sequence),
                (&r.payload, r.id, r.sequence)
            );
        }
    }
    for (k, href) in [(key.as_str(), "changed"), ("g", "new")] {
        assert_eq!(
            rows[k]
                .payload
                .column_by_name("assets")
                .unwrap()
                .as_struct()
                .column(0)
                .as_string::<i32>()
                .value(0),
            href
        );
    }
    for (snapshot, expected) in &history {
        same(expected, &scan_snapshot(&latest, *snapshot).await);
    }
    same(&after, &scan_snapshot(&latest, id).await);
}

#[tokio::test]
async fn compact_without_file_reduction_discards_output() {
    let f = Fixture::new().await;
    let mut creation = f.creation();
    creation
        .properties
        .insert("write.target-file-size-bytes".into(), "1".into());
    f.create(creation).await;
    let recorded = Arc::new(RecordingCatalog::new(f.catalog.clone()));
    let writer = f.writer_with(recorded.clone());
    for item in SEED {
        post(&writer, &[item]).await;
    }
    let base = reload(&f).await;
    let root = Path::new(base.metadata().location());
    let before = tree(root);
    assert_eq!(
        writer.compact(1 << 20).await.unwrap(),
        Compaction::NoReduction
    );
    assert_eq!(recorded.calls().1.len(), 3);
    assert_eq!(tree(root), before);
    assert_eq!(reload(&f).await.metadata(), base.metadata());
}

#[tokio::test]
async fn repeated_first_fit_can_miss_a_reducible_pair() {
    let f = Fixture::new().await;
    let mut creation = f.creation();
    creation
        .properties
        .insert("write.target-file-size-bytes".into(), "4096".into());
    f.create(creation).await;
    let writer = f.writer();
    // Each large batch exceeds the rolling target on its own. Seed those
    // manifests first so first-fit selects them ahead of the smaller pair.
    use std::fmt::Write;
    let mut large = String::new();
    for i in 0_u32..8192 {
        write!(large, "{:08x}", i.wrapping_mul(2654435761)).unwrap();
    }
    post(&writer, &[("c", &large)]).await;
    post(&writer, &[("d", &large)]).await;
    post(&writer, &SEED[..1]).await;
    let last = post(&writer, &SEED[1..2]).await;
    let table = reload(&f).await;
    let before = scan_snapshot(&table, last.snapshot_id).await;
    let size = |id: &str| fs::metadata(&before[id].path).unwrap().len();
    let mut sizes = vec![];
    rewrite::inspect(&table, table.identifier(), &|| Ok(()), |file| {
        sizes.push(file.file_size_in_bytes())
    })
    .await
    .unwrap();
    assert_eq!(sizes, [size("c"), size("d"), size("a"), size("b")]);
    let small = size("a") + size("b");
    assert!(size("c") > small && size("d") > small);
    let root = Path::new(table.metadata().location());
    let files = tree(root);
    let hooks = faults::install(table.metadata().location());
    for round in 1..=2 {
        assert_eq!(
            writer.compact(1 << 20).await.unwrap(),
            Compaction::NoReduction
        );
        assert_eq!(hooks.closes(), 2 * round);
        assert_eq!(tree(root), files);
        assert_eq!(reload(&f).await.metadata(), table.metadata());
    }
    let Compaction::Replaced(snapshot) = writer.compact(small).await.unwrap() else {
        panic!("expected the smaller pair to fit")
    };
    let after = scan_snapshot(&reload(&f).await, snapshot).await;
    same(&before, &after);
    assert_eq!(after["a"].path, after["b"].path);
    for id in ["c", "d"] {
        assert_eq!(before[id].path, after[id].path);
    }
}

#[tokio::test]
async fn compact_multiple_batches_with_null_geometries() {
    let f = Fixture::new().await;
    let mut creation = f.creation();
    creation.schema = item_schema(points(&[]).schema_ref()).unwrap();
    f.create(creation).await;
    let writer = f.writer();
    for prefix in ["a", "b"] {
        let ids: Vec<_> = (0..513).map(|i| format!("{prefix}{i}")).collect();
        let items: Vec<_> = ids.iter().map(|id| (id.as_str(), "asset")).collect();
        let batch = points(&items);
        let mut columns = batch.columns().to_vec();
        let valid = arrow_buffer::NullBuffer::from_iter((0..513).map(|i| i % 2 == 1));
        let geometry = columns[3].as_binary::<i32>();
        columns[3] = Arc::new(BinaryArray::from_iter(
            geometry
                .iter()
                .enumerate()
                .map(|(i, v)| v.filter(|_| valid.is_valid(i))),
        ));
        let bbox = columns.last().unwrap().as_struct();
        *columns.last_mut().unwrap() = Arc::new(StructArray::new(
            bbox.fields().clone(),
            bbox.columns().to_vec(),
            Some(valid),
        ));
        let batch = RecordBatch::try_new(batch.schema(), columns).unwrap();
        writer
            .post(
                RecordBatchIterator::new([Ok(batch)], points(&[]).schema()),
                WriteMode::Append,
            )
            .await
            .unwrap();
    }
    let table = reload(&f).await;
    let parent = table.metadata().current_snapshot_id().unwrap();
    let before = scan_snapshot(&table, parent).await;
    assert_eq!(before.len(), 1026);
    let Compaction::Replaced(id) = writer.compact(1 << 20).await.unwrap() else {
        panic!("expected a replacement")
    };
    let latest = reload(&f).await;
    let after = scan_snapshot(&latest, id).await;
    same(&before, &after);
    same(&before, &scan_snapshot(&latest, parent).await);
    let q = SearchRequest::new().bbox(Bbox::TwoDimensional([-1., 6., 6., 13.]));
    let mut result = search(&latest, q).await.unwrap();
    let mut count = 0;
    while let Some(batch) = result.batches.try_next().await.unwrap() {
        assert_eq!(batch.column_by_name("geometry").unwrap().null_count(), 0);
        count += batch.num_rows();
    }
    assert_eq!(count, 512);
}

#[tokio::test]
async fn compact_staging_errors_clean_only_attempt_files() {
    for close in [false, true] {
        let f = Fixture::new().await;
        let seed = Populated::new(&f, false).await;
        let recorded = Arc::new(RecordingCatalog::new(f.catalog.clone()));
        let writer = f.writer_with(recorded.clone());
        let error = IcebergError::new(ErrorKind::Unexpected, "compaction fault");
        if close {
            seed.hooks.fail_close(0, error);
        } else {
            seed.hooks.fail_write(1, error);
        }
        let error = writer.compact(1 << 20).await.unwrap_err();
        assert!(error.to_string().contains("compaction fault"), "{error:?}");
        assert_eq!(seed.hooks.closes(), 1);
        seed.assert_unpublished(&f, &recorded).await;
        seed.assert_warehouse(&[]);
        assert!(matches!(
            writer.compact(1 << 20).await.unwrap(),
            Compaction::Replaced(_)
        ));
    }
}

#[tokio::test]
async fn compact_panic_blocks_both_operations_and_preserves_paths() {
    for publishing in [false, true] {
        let f = Fixture::new().await;
        let seed = Populated::new(&f, !publishing).await;
        let recorded = Arc::new(RecordingCatalog::new(f.catalog.clone()));
        let writer = f.writer_with(recorded.clone());
        let (entered, release) = if publishing {
            let (entered, release) = recorded.pause_next_update();
            (entered, (Some(release), None))
        } else {
            let (entered, release) = seed.hooks.pause_after_write(1);
            (entered, (None, Some(release)))
        };
        let mut active = Box::pin(writer.compact(1 << 20));
        assert!(futures::poll!(&mut active).is_pending());
        timeout(WATCHDOG, entered).await.unwrap().unwrap();
        let first = seed.hooks.built()[0].clone();
        assert!(Path::new(&first).is_file());
        drop(release);
        assert!(matches!(active.await, Err(Error::AttemptWorkerLost(_))));
        assert!(matches!(
            writer.compact(1 << 20).await,
            Err(Error::AttemptBlocked(_))
        ));
        assert!(matches!(
            writer.post(untouched_reader(), WriteMode::Upsert).await,
            Err(Error::AttemptBlocked(_))
        ));
        assert!(Path::new(&first).is_file());
        assert_eq!(reload(&f).await.metadata(), seed.table.metadata());
    }
}

#[tokio::test]
async fn compact_cancel_before_commit() {
    let f = Fixture::new().await;
    let (base, _) = seed(&f).await;
    let root = Path::new(base.metadata().location());
    let before = tree(root);
    let recorded = Arc::new(RecordingCatalog::new(f.catalog.clone()));
    let writer = f.writer_with(recorded.clone());
    let (gate, entered, release) = Gate::new();
    *writer.config.events.before_commit.lock().unwrap() = Some(gate);
    let mut active = Box::pin(writer.compact(1 << 20));
    assert!(futures::poll!(&mut active).is_pending());
    timeout(WATCHDOG, entered).await.unwrap().unwrap();
    assert_eq!(tree(root).len(), before.len() + 1);
    drop(active);
    let mut follower = Box::pin(writer.compact(0));
    assert!(futures::poll!(&mut follower).is_pending());
    release.send(()).unwrap();
    assert_eq!(
        timeout(WATCHDOG, follower).await.unwrap().unwrap(),
        Compaction::NoPair
    );
    assert!(recorded.calls().1.is_empty());
    assert_eq!(tree(root), before);
}

#[tokio::test]
async fn compact_stale_base() {
    let f = Fixture::new().await;
    let (base, _) = seed(&f).await;
    let root = Path::new(base.metadata().location()).join("data");
    let recorded = Arc::new(RecordingCatalog::new(f.catalog.clone()));
    let writer = f.writer_with(recorded.clone());
    let (gate, entered, release) = Gate::new();
    *writer.config.events.before_commit.lock().unwrap() = Some(gate);
    let mut active = Box::pin(writer.compact(1 << 20));
    assert!(futures::poll!(&mut active).is_pending());
    timeout(WATCHDOG, entered).await.unwrap().unwrap();
    let pending = tree(&root);
    assert_eq!(pending.len(), 4);
    let other = write(&f.writer(), &[("g", "outside")]).await;
    release.send(()).unwrap();
    assert!(matches!(active.await, Err(Error::CommitConflict { .. })));
    assert!(recorded.calls().1.is_empty());
    assert_eq!(tree(&root).len(), 4);
    let current = reload(&f).await;
    assert_eq!(
        current.metadata().current_snapshot_id(),
        Some(other.snapshot_id)
    );
    for r in scan_snapshot(&current, other.snapshot_id).await.values() {
        assert!(Path::new(&r.path).is_file());
    }
    assert!(matches!(
        writer.compact(1 << 20).await.unwrap(),
        Compaction::Replaced(_)
    ));
}

#[tokio::test]
async fn compact_unknown_blocks_followers() {
    for applied in [false, true] {
        let f = Fixture::new().await;
        let (base, _) = seed(&f).await;
        let root = Path::new(base.metadata().location()).join("data");
        let recorded = Arc::new(RecordingCatalog::new(f.catalog.clone()));
        let writer = f.writer_with(recorded.clone());
        let fault = IcebergError::new(ErrorKind::Unexpected, "lost reply").with_retryable(true);
        recorded.fault_next_update(if applied {
            UpdateFault::AfterApply(fault)
        } else {
            UpdateFault::BeforeApply(fault)
        });
        let (entered, release) = recorded.pause_next_update();
        let mut active = Box::pin(writer.compact(1 << 20));
        assert!(futures::poll!(&mut active).is_pending());
        timeout(WATCHDOG, entered).await.unwrap().unwrap();
        let pending = tree(&root);
        assert_eq!(pending.len(), 4);
        let mut follower = Box::pin(writer.post(untouched_reader(), WriteMode::Upsert));
        assert!(futures::poll!(&mut follower).is_pending());
        if applied {
            drop(active);
            assert!(futures::poll!(&mut follower).is_pending());
            release.send(()).unwrap();
        } else {
            release.send(()).unwrap();
            assert!(matches!(active.await, Err(Error::CommitUnknown { .. })));
        }
        assert!(matches!(
            timeout(WATCHDOG, follower).await.unwrap(),
            Err(Error::AttemptBlocked(_))
        ));
        assert!(matches!(
            writer.compact(1 << 20).await,
            Err(Error::AttemptBlocked(_))
        ));
        assert_eq!(recorded.calls().1.len(), 1);
        assert_eq!(pending, tree(&root));
        let current = reload(&f).await;
        assert_eq!(
            current.metadata().snapshots().len(),
            3 + usize::from(applied)
        );
        same(
            &scan_snapshot(&base, base.metadata().current_snapshot_id().unwrap()).await,
            &scan_snapshot(&current, current.metadata().current_snapshot_id().unwrap()).await,
        );
    }
}
