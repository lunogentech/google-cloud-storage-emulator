//! Turns rustdoc's JSON for the crate (stdin) into the @sdk and @surface lines, at image build time.
//! Left out: the builders and messages generated from the gRPC API, some 1600 setters.
use serde_json::{Value, json};
use std::collections::BTreeSet;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let doc: Value = serde_json::from_reader(std::io::stdin())?;
    println!("@sdk {}", json!({"name": "google-cloud-storage", "version": doc["crate_version"]}));
    let path = |id: &Value| -> Option<Vec<&str>> { doc["paths"][id.to_string()]["path"].as_array()?.iter().map(Value::as_str).collect() };
    let mut out = BTreeSet::new();
    for item in doc["index"].as_object().unwrap().values() {
        let (kind, inner) = item["inner"].as_object().unwrap().iter().next().unwrap();
        let owner = match kind.as_str() {
            "impl" if inner["trait"].is_null() => path(&inner["for"]["resolved_path"]["id"]),
            "trait" => path(&item["id"]),
            _ => None,
        };
        let Some(owner) = owner else { continue };
        if owner.iter().any(|p| ["generated", "model", "storage_control"].contains(p)) {
            continue;
        }
        for id in inner["items"].as_array().unwrap() {
            let member = &doc["index"][id.to_string()];
            // The methods of a trait have the visibility "default".
            if member["inner"].get("function").is_some() && member["visibility"] != "crate" {
                out.insert(format!("{}.{}", owner.last().unwrap(), member["name"].as_str().unwrap()));
            }
        }
    }
    out.iter().for_each(|m| println!("@surface {m}"));
    Ok(())
}
