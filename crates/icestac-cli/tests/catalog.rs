mod table;

use std::fs::{self, File};
use std::process::{Command, Output};

use serde_json::{Value, json};
use tempfile::tempdir_in;

fn cli() -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_icestac"));
    cmd.env_remove("ICESTAC_CONFIG_JSON");
    cmd
}

fn success(output: Output) -> Value {
    assert!(output.status.success(), "{output:?}");
    serde_json::from_slice(&output.stdout).unwrap()
}

fn failure(output: Output, expected: &str) {
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    let message = String::from_utf8(output.stderr).unwrap();
    assert!(message.contains(expected), "{message}");
    assert!(!message.contains("private-marker"));
}

#[test]
fn reopen_custom_root_in_another_process() {
    let dir = tempdir_in(env!("CARGO_MANIFEST_DIR")).unwrap();
    let db = dir.path().join("catalog.db");
    File::create_new(&db).unwrap();
    let uri = format!("sqlite://{}?mode=rw", db.display());
    let warehouse = dir.path().join("warehouse");
    fs::create_dir(&warehouse).unwrap();
    let config = dir.path().join("icestac.toml");
    fs::write(
        &config,
        format!(
            r#"storage = "local"
[catalog]
type = "sql"
name = "local"
[catalog.properties]
uri = "{uri}"
warehouse = "{}"
"sql.bind-style" = "QMark"
"#,
            warehouse.display()
        ),
    )
    .unwrap();
    let init = || {
        cli()
            .arg("--config")
            .arg(&config)
            .args([
                "init",
                "--root-id",
                "archive",
                "--description",
                "Local archive",
            ])
            .output()
            .unwrap()
    };
    assert_eq!(success(init()), json!({"root_id":"archive"}));
    failure(init(), "already initialized");
    let env = json!({"storage":"local", "namespace":"icestac", "table":"catalog",
        "catalog":{"type":"sql", "name":"local", "properties":{
            "uri":uri, "warehouse":warehouse, "sql.bind-style":"QMark"
        }}
    });
    let get = |id: &str| {
        cli()
            .env("ICESTAC_CONFIG_JSON", env.to_string())
            .args(["catalog", "get", id])
            .output()
            .unwrap()
    };
    let root = success(get("archive"));
    assert_eq!(root["type"], "Catalog");
    assert_eq!(root["id"], "archive");
    assert_eq!(root["description"], "Local archive");
    failure(get("root"), "not found");
}

fn local_cli(dir: &std::path::Path) -> impl Fn(&[&str]) -> Output + '_ {
    local_cli_with_scratch(dir, None)
}

fn local_cli_with_scratch(
    dir: &std::path::Path,
    scratch: Option<std::path::PathBuf>,
) -> impl Fn(&[&str]) -> Output + '_ {
    let db = dir.join("catalog.db");
    File::create_new(&db).unwrap();
    let warehouse = dir.join("warehouse");
    fs::create_dir(&warehouse).unwrap();
    let mut config = json!({"storage":"local", "catalog":{
        "type":"sql", "name":"local", "properties":{
            "uri":format!("sqlite://{}?mode=rw", db.display()),
            "warehouse":warehouse, "sql.bind-style":"QMark"
        }
    }});
    if let Some(root) = scratch {
        config["scratch_root"] = json!(root);
    }
    let config = config.to_string();
    let run = move |args: &[&str]| {
        cli()
            .current_dir(dir)
            .env("ICESTAC_CONFIG_JSON", &config)
            .args(args)
            .output()
            .unwrap()
    };
    success(run(&[
        "init",
        "--root-id",
        "my archive",
        "--description",
        "Archive",
    ]));
    run
}

#[test]
fn add_and_reopen_records_with_multiple_parents() {
    let dir = tempdir_in(env!("CARGO_MANIFEST_DIR")).unwrap();
    let run = local_cli(dir.path());
    let parent = "a/b#%";
    fs::write(
        dir.path().join("catalog.json"),
        json!({
            "type":"Catalog", "id":parent, "description":"Optical", "links":[]
        })
        .to_string(),
    )
    .unwrap();
    assert_eq!(
        success(run(&["catalog", "add", "catalog.json"])),
        json!({"id":parent})
    );
    fs::write(
        dir.path().join("collection.json"),
        json!({
            "type":"Collection", "id":"s2", "description":"Scenes", "license":"proprietary",
            "extent":{"spatial":{"bbox":[[-5,-5,5,5]]},"temporal":{"interval":[[null,null]]}},
            "links":[{"rel":"related","href":"https://example.org"}]
        })
        .to_string(),
    )
    .unwrap();
    assert_eq!(
        success(run(&[
            "collection",
            "add",
            "collection.json",
            "--parent",
            parent,
            "--parent",
            "my archive"
        ])),
        json!({"id":"s2"})
    );
    let catalog = success(run(&["catalog", "get", parent]));
    let links = catalog["links"].as_array().unwrap();
    assert!(links.contains(&json!({"rel":"parent","href":"#id=my%20archive"})));
    assert!(links.contains(&json!({"rel":"child","href":"#id=s2"})));
    let collection = success(run(&["collection", "get", "s2"]));
    assert_eq!(collection["type"], "Collection");
    assert_eq!(collection["license"], "proprietary");
    let links = collection["links"].as_array().unwrap();
    assert!(links.contains(&json!({"rel":"parent","href":"#id=a%2Fb%23%25"})));
    assert!(links.contains(&json!({"rel":"parent","href":"#id=my%20archive"})));
    assert!(links.contains(&json!({"rel":"related","href":"https://example.org"})));
    failure(run(&["catalog", "get", "s2"]), "not a Catalog");
    failure(run(&["collection", "get", parent]), "not a Collection");
}

#[test]
fn list_full_records_by_type_and_direct_parent() {
    let dir = tempdir_in(env!("CARGO_MANIFEST_DIR")).unwrap();
    let run = local_cli(dir.path());
    let root = "my archive";
    let optical = "a b/#%";
    let file = dir.path().join("record.json");
    for (kind, id, parents) in [
        ("Catalog", optical, &[][..]),
        ("Collection", "scenes", &[optical]),
        ("Collection", "shared", &["scenes", root]),
        ("Catalog", "nested", &["scenes"]),
    ] {
        let mut record = json!({"type":kind, "id":id, "description":id, "links":[]});
        if kind == "Collection" {
            record["license"] = json!("proprietary");
        }
        fs::write(&file, record.to_string()).unwrap();
        let command = kind.to_lowercase();
        let mut args = vec![command.as_str(), "add", "record.json"];
        for parent in parents {
            args.extend(["--parent", *parent]);
        }
        success(run(&args));
    }
    let archive = success(run(&["catalog", "get", root]));
    let optical_record = success(run(&["catalog", "get", optical]));
    let nested = success(run(&["catalog", "get", "nested"]));
    let scenes = success(run(&["collection", "get", "scenes"]));
    let shared = success(run(&["collection", "get", "shared"]));
    let check = |args: &[&str], expected: &[&Value]| {
        let result = success(run(args));
        let records = result.as_array().unwrap();
        assert_eq!(records.len(), expected.len(), "{args:?}");
        for record in expected {
            assert!(records.contains(record), "{args:?}: missing {record}");
        }
    };
    check(&["catalog", "list"], &[&archive, &optical_record, &nested]);
    check(&["collection", "list"], &[&scenes, &shared]);
    check(&["catalog", "list", "--parent", root], &[&optical_record]);
    check(&["collection", "list", "--parent", root], &[&shared]);
    check(&["collection", "list", "--parent", optical], &[&scenes]);
    check(&["catalog", "list", "--parent", "scenes"], &[&nested]);
    check(&["collection", "list", "--parent", "scenes"], &[&shared]);
    check(&["catalog", "list", "--parent", optical], &[]);
    check(&["collection", "list", "--parent", "nested"], &[]);
}

#[test]
fn list_distinguishes_unknown_parents_from_empty_results() {
    let dir = tempdir_in(env!("CARGO_MANIFEST_DIR")).unwrap();
    let run = local_cli(dir.path());
    assert_eq!(success(run(&["collection", "list"])), json!([]));
    for kind in ["catalog", "collection"] {
        failure(
            run(&[kind, "list", "--parent", "private-marker"]),
            "parent not found",
        );
    }
}

#[test]
fn rejected_adds_leave_the_root_unchanged() {
    let dir = tempdir_in(env!("CARGO_MANIFEST_DIR")).unwrap();
    let run = local_cli(dir.path());
    let root = || success(run(&["catalog", "get", "my archive"]));
    let before = root();
    let file = dir.path().join("record.json");
    let add = ["catalog", "add", "record.json"];
    let mut input = json!({"id":"new","description":"private-marker","links":[]});
    fs::write(&file, input.to_string()).unwrap();
    failure(run(&add), "expected type Catalog");
    input["type"] = json!("Catalog");
    fs::write(&file, input.to_string()).unwrap();
    failure(
        run(&["collection", "add", "record.json"]),
        "expected type Collection",
    );
    failure(
        run(&["catalog", "add", "record.json", "--parent", "missing"]),
        "parent not found",
    );
    input["links"] = json!([{"rel":"self","href":"private-marker"}]);
    fs::write(&file, input.to_string()).unwrap();
    failure(run(&add), "managed by icestac");
    failure(run(&["catalog", "get", "new"]), "not found");
    input = json!({"type":"Collection","id":"my archive","description":"Duplicate","license":"MIT","links":[]});
    fs::write(&file, input.to_string()).unwrap();
    failure(run(&add), "expected type Catalog");
    failure(run(&["collection", "add", "record.json"]), "already exists");
    failure(run(&["collection", "get", "missing"]), "not found");
    assert_eq!(root(), before);
}

#[test]
#[ignore = "requires the MinIO bucket from crates/icestac-cli/compose.yaml"]
fn sqlite_with_minio() {
    let dir = tempdir_in(env!("CARGO_MANIFEST_DIR")).unwrap();
    let db = dir.path().join("catalog.db");
    File::create_new(&db).unwrap();
    let config = json!({
        "storage": "s3",
        "catalog": {"type": "sql", "name": "local", "properties": {
            "uri": format!("sqlite://{}?mode=rw", db.display()),
            "warehouse": format!("s3://warehouse/{}", dir.path().file_name().unwrap().to_str().unwrap()),
            "sql.bind-style": "QMark",
            "s3.region": "us-east-1",
            "s3.endpoint": "http://127.0.0.1:19000",
            "s3.path-style-access": "true",
            "s3.disable-ec2-metadata": "true"
        }}
    });
    let isolated = || {
        let mut cmd = cli();
        cmd.env_clear()
            .current_dir(dir.path())
            .env("HOME", dir.path())
            .env("ICESTAC_CONFIG_JSON", config.to_string());
        cmd
    };
    let init = isolated()
        .env("AWS_ACCESS_KEY_ID", "icestac-test")
        .env("AWS_SECRET_ACCESS_KEY", "icestac-test-secret")
        .args(["init", "--description", "MinIO archive"])
        .output()
        .unwrap();
    assert_eq!(success(init), json!({"root_id":"root"}));
    let profile = dir.path().join("credentials");
    fs::write(
        &profile,
        "[reader]\naws_access_key_id = icestac-test\naws_secret_access_key = icestac-test-secret\n",
    )
    .unwrap();
    let get = isolated()
        .env("AWS_SHARED_CREDENTIALS_FILE", profile)
        .env("AWS_PROFILE", "reader")
        .args(["catalog", "get", "root"])
        .output()
        .unwrap();
    assert_eq!(success(get)["description"], "MinIO archive");
    assert!(!dir.path().join("s3:").exists());
}

#[test]
fn reject_mismatched_sql_storage_before_connecting() {
    for (storage, warehouse) in [("local", "s3://bucket/prefix"), ("s3", "/local")] {
        let config = json!({"storage":storage,"catalog":{"type":"sql","name":"local",
            "properties":{"warehouse":warehouse,"uri":"private-marker"}}});
        failure(
            cli()
                .env("ICESTAC_CONFIG_JSON", config.to_string())
                .args(["init", "--description", "test"])
                .output()
                .unwrap(),
            "storage requires",
        );
    }
}

#[test]
fn reject_ambiguous_or_invalid_settings_without_echoing_values() {
    let run = |value: &str| {
        cli()
            .env("ICESTAC_CONFIG_JSON", value)
            .args(["catalog", "get", "root"])
            .output()
            .unwrap()
    };
    failure(
        cli()
            .env("ICESTAC_CONFIG_JSON", "private-marker")
            .args(["--config", "missing", "catalog", "get", "root"])
            .output()
            .unwrap(),
        "exactly one",
    );
    failure(run("private-marker"), "invalid ICESTAC_CONFIG_JSON");
    let mut config = json!({"catalog":{"type":"sql","name":"local","properties":{"uri":"private-marker","warehouse":"/unused","sql.bind-style":42}},"storage":"local"});
    failure(run(&config.to_string()), "invalid ICESTAC_CONFIG_JSON");
    config["catalog"]["properties"]["sql.bind-style"] = json!("QMark");
    failure(run(&config.to_string()), "cannot load Iceberg catalog");
    config["storage"] = json!("private-marker");
    failure(run(&config.to_string()), "unsupported storage");
    config["catalog"]["type"] = json!("private-marker");
    failure(run(&config.to_string()), "unsupported catalog.type");
}
