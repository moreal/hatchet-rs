//! `cargo xtask check-rest`: every REST operation `hatchet-rest` calls must
//! be in the OpenAPI spec vendored in `api-contracts/openapi/` exactly as
//! the client sends it — method, path, operationId, query parameter names,
//! request body schema, success status and response schema. The route table
//! is `crates/hatchet-rest/src/routes.rs`, compiled into this binary as a
//! module so the xtask need not build reqwest to read it.
//!
//! It also follows every `$ref` in every file of the spec, so a vendoring
//! that lost a file fails here instead of somewhere confusing later.

use std::collections::HashMap;
use std::fs;
use std::path::{Component, Path, PathBuf};

use yaml_rust2::{Yaml, YamlLoader};

#[path = "../../crates/hatchet-rest/src/routes.rs"]
mod routes;

use routes::{Operation, Route};

pub fn run(args: &[String], workspace_root: &Path) -> Result<(), String> {
    if !args.is_empty() {
        return Err("usage: cargo xtask check-rest".to_string());
    }
    let mut spec = Spec::new(&workspace_root.join("api-contracts/openapi"));
    let resolved = spec.check_all_refs()?;
    let routes: Vec<Route> = Operation::ALL.iter().map(|op| op.route()).collect();
    spec.check_routes(&routes)?;
    println!(
        "check-rest: {} operations match api-contracts/openapi ({resolved} $refs resolved)",
        routes.len()
    );
    Ok(())
}

/// The spec's files, parsed on first use.
struct Spec {
    root: PathBuf,
    files: HashMap<PathBuf, Yaml>,
}

impl Spec {
    fn new(root: &Path) -> Self {
        Spec {
            root: root.to_path_buf(),
            files: HashMap::new(),
        }
    }

    fn doc(&mut self, path: &Path) -> Result<&Yaml, String> {
        if !self.files.contains_key(path) {
            let text =
                fs::read_to_string(path).map_err(|e| format!("reading {}: {e}", path.display()))?;
            let mut docs = YamlLoader::load_from_str(&text)
                .map_err(|e| format!("parsing {}: {e}", path.display()))?;
            if docs.is_empty() {
                return Err(format!("{} holds no YAML document", path.display()));
            }
            self.files.insert(path.to_path_buf(), docs.swap_remove(0));
        }
        Ok(&self.files[path])
    }

    /// Follows `reference` — `file#/a/b`, `#/a/b` or `file` — from the
    /// document at `from`. Returns the file the target lives in, and the
    /// target.
    fn resolve(&mut self, from: &Path, reference: &str) -> Result<(PathBuf, Yaml), String> {
        let (file, pointer) = reference.split_once('#').unwrap_or((reference, ""));
        let target = if file.is_empty() {
            from.to_path_buf()
        } else {
            normalize(
                &from
                    .parent()
                    .expect("a spec file has a directory")
                    .join(file),
            )
        };
        let mut node = self.doc(&target)?;
        for key in pointer.split('/').filter(|key| !key.is_empty()) {
            let key = key.replace("~1", "/").replace("~0", "~");
            node = &node[key.as_str()];
            if node.is_badvalue() {
                return Err(format!(
                    "{}: `$ref: {reference}` points at nothing (no `{key}` in {})",
                    from.display(),
                    target.display()
                ));
            }
        }
        Ok((target, node.clone()))
    }

    /// Follows a schema reference through `_index.yaml` to the schema itself.
    fn resolve_schema(&mut self, from: &Path, reference: &str) -> Result<(), String> {
        let (file, node) = self.resolve(from, reference)?;
        match node["$ref"].as_str() {
            Some(inner) => {
                let inner = inner.to_string();
                self.resolve(&file, &inner).map(drop)
            }
            None => Ok(()),
        }
    }

    /// Follows every `$ref` in every YAML file under the root.
    fn check_all_refs(&mut self) -> Result<usize, String> {
        let mut files = Vec::new();
        yaml_files(&self.root, &mut files)?;
        files.sort();
        let mut refs = Vec::new();
        for file in &files {
            let doc = self.doc(file)?.clone();
            collect_refs(&doc, file, &mut refs);
        }
        for (file, reference) in &refs {
            self.resolve(file, reference)?;
        }
        Ok(refs.len())
    }

    fn check_routes(&mut self, routes: &[Route]) -> Result<(), String> {
        let index = self.root.join("openapi.yaml");
        let problems: Vec<String> = routes
            .iter()
            .filter_map(|route| {
                self.check_route(&index, route).err().map(|problem| {
                    format!(
                        "{} {} ({}): {problem}",
                        route.method.as_str(),
                        route.path,
                        route.operation_id
                    )
                })
            })
            .collect();
        if problems.is_empty() {
            Ok(())
        } else {
            Err(format!(
                "{} route(s) do not match api-contracts/openapi:\n  {}",
                problems.len(),
                problems.join("\n  ")
            ))
        }
    }

    fn check_route(&mut self, index: &Path, route: &Route) -> Result<(), String> {
        let item = self.doc(index)?["paths"][route.path].clone();
        if item.is_badvalue() {
            return Err("no such path in openapi.yaml".to_string());
        }
        let (file, item) = match item["$ref"].as_str() {
            Some(reference) => {
                let reference = reference.to_string();
                self.resolve(index, &reference)?
            }
            None => (index.to_path_buf(), item),
        };
        let op = item[route.method.spec_key()].clone();
        if op.is_badvalue() {
            return Err(format!(
                "the path has no `{}` operation",
                route.method.spec_key()
            ));
        }

        let id = op["operationId"].as_str().unwrap_or("<none>");
        if id != route.operation_id {
            return Err(format!("the spec's operationId is `{id}`"));
        }

        let declared = self.query_parameters(&file, &op)?;
        for name in route.query {
            if !declared.iter().any(|(declared, _)| declared == name) {
                let names: Vec<&str> = declared.iter().map(|(name, _)| name.as_str()).collect();
                return Err(format!(
                    "no query parameter `{name}` (the spec declares: {})",
                    names.join(", ")
                ));
            }
        }
        // A required parameter the table cannot send would make every call
        // a 400 on an engine that validates it.
        if let Some((missing, _)) = declared
            .iter()
            .find(|(name, required)| *required && !route.query.contains(&name.as_str()))
        {
            return Err(format!(
                "the spec requires query parameter `{missing}`, which the route does not list"
            ));
        }

        let body_ref = op["requestBody"]["content"]["application/json"]["schema"]["$ref"]
            .as_str()
            .map(str::to_string);
        match (route.body, body_ref.as_deref()) {
            (None, None) if op["requestBody"].is_badvalue() => {}
            (Some(want), Some(reference)) if schema_name(reference) == want => {
                self.resolve_schema(&file, reference)?;
            }
            (_, got) => {
                return Err(format!(
                    "the spec's request body is {}",
                    describe(got, &op["requestBody"])
                ));
            }
        }

        let response = response_for(&op, route.success)
            .ok_or_else(|| format!("the spec has no `{}` response", route.success))?;
        let response_ref = response["content"]["application/json"]["schema"]["$ref"]
            .as_str()
            .map(str::to_string);
        match (route.response, response_ref.as_deref()) {
            (None, None) if response["content"].is_badvalue() => Ok(()),
            (Some(want), Some(reference)) if schema_name(reference) == want => {
                self.resolve_schema(&file, reference)
            }
            (_, got) => Err(format!(
                "the spec's `{}` response body is {}",
                route.success,
                describe(got, &response["content"])
            )),
        }
    }

    /// The operation's query parameters: `(name, required)`.
    fn query_parameters(&mut self, file: &Path, op: &Yaml) -> Result<Vec<(String, bool)>, String> {
        let mut names = Vec::new();
        for parameter in op["parameters"].as_vec().map(Vec::as_slice).unwrap_or(&[]) {
            let parameter = match parameter["$ref"].as_str() {
                Some(reference) => {
                    let reference = reference.to_string();
                    self.resolve(file, &reference)?.1
                }
                None => parameter.clone(),
            };
            if parameter["in"].as_str() == Some("query")
                && let Some(name) = parameter["name"].as_str()
            {
                names.push((
                    name.to_string(),
                    parameter["required"].as_bool() == Some(true),
                ));
            }
        }
        Ok(names)
    }
}

/// `a/b/../c/./d` → `a/c/d`, without touching the file system.
fn normalize(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for part in path.components() {
        match part {
            Component::ParentDir => {
                out.pop();
            }
            Component::CurDir => {}
            other => out.push(other.as_os_str()),
        }
    }
    out
}

fn yaml_files(dir: &Path, out: &mut Vec<PathBuf>) -> Result<(), String> {
    let entries = fs::read_dir(dir).map_err(|e| format!("reading {}: {e}", dir.display()))?;
    for entry in entries {
        let path = entry
            .map_err(|e| format!("reading {}: {e}", dir.display()))?
            .path();
        if path.is_dir() {
            yaml_files(&path, out)?;
        } else if path.extension().is_some_and(|ext| ext == "yaml") {
            out.push(path);
        }
    }
    Ok(())
}

fn collect_refs(node: &Yaml, file: &Path, out: &mut Vec<(PathBuf, String)>) {
    match node {
        Yaml::Hash(hash) => {
            for (key, value) in hash {
                if key.as_str() == Some("$ref")
                    && let Some(reference) = value.as_str()
                {
                    out.push((file.to_path_buf(), reference.to_string()));
                } else {
                    collect_refs(value, file, out);
                }
            }
        }
        Yaml::Array(items) => {
            for item in items {
                collect_refs(item, file, out);
            }
        }
        _ => {}
    }
}

/// A response by status code, whether the YAML key is `"200"` or `200`.
fn response_for(op: &Yaml, status: u16) -> Option<Yaml> {
    op["responses"].as_hash()?.iter().find_map(|(key, value)| {
        let matches = key.as_str() == Some(status.to_string().as_str())
            || key.as_i64() == Some(i64::from(status));
        matches.then(|| value.clone())
    })
}

/// What the spec has where a route expected a schema: the schema's name,
/// or why there is none.
fn describe(reference: Option<&str>, node: &Yaml) -> String {
    match reference {
        Some(reference) => format!("`{}`", schema_name(reference)),
        None if node.is_badvalue() => "absent".to_string(),
        None => "not a JSON `$ref` to a named schema".to_string(),
    }
}

/// `../../components/schemas/_index.yaml#/V1Filter` → `V1Filter`.
fn schema_name(reference: &str) -> &str {
    reference.rsplit('/').next().unwrap_or(reference)
}

#[cfg(test)]
mod tests {
    use super::routes::Method;
    use super::*;

    fn workspace_root() -> PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap()
            .to_path_buf()
    }

    fn vendored() -> Spec {
        Spec::new(&workspace_root().join("api-contracts/openapi"))
    }

    fn all_routes() -> Vec<Route> {
        Operation::ALL.iter().map(|op| op.route()).collect()
    }

    #[test]
    fn every_route_matches_the_vendored_spec() {
        vendored().check_routes(&all_routes()).unwrap();
    }

    #[test]
    fn every_ref_in_the_vendored_spec_resolves() {
        let resolved = vendored().check_all_refs().unwrap();
        // 48 files that refer to each other throughout; a handful would
        // mean the walk stopped early.
        assert!(resolved > 300, "only {resolved} $refs were followed");
    }

    #[test]
    fn run_checks_the_workspace_spec() {
        run(&[], &workspace_root()).unwrap();
    }

    #[test]
    fn run_rejects_arguments() {
        let err = run(&["extra".to_string()], &workspace_root()).unwrap_err();
        assert!(err.contains("usage"), "{err}");
    }

    /// Criterion 1's negative half: a route the spec does not have fails,
    /// and the message names it.
    #[test]
    fn a_route_with_a_wrong_path_fails() {
        let mut route = Operation::V1WorkflowRunList.route();
        route.path = "/api/v1/stable/tenants/{tenant}/workflow-run";
        let err = vendored().check_routes(&[route]).unwrap_err();
        assert!(err.contains("no such path"), "{err}");
        assert!(err.contains("/workflow-run "), "{err}");
    }

    #[test]
    fn a_route_with_the_wrong_method_fails() {
        // `/api/v1/workers/{worker}` has only `get` and `patch`.
        let mut route = Operation::WorkerGet.route();
        route.method = Method::Delete;
        let err = vendored().check_routes(&[route]).unwrap_err();
        assert!(err.contains("no `delete` operation"), "{err}");
    }

    #[test]
    fn a_route_with_a_stale_operation_id_fails() {
        let mut route = Operation::TenantGet.route();
        route.operation_id = "tenant:fetch";
        let err = vendored().check_routes(&[route]).unwrap_err();
        assert!(err.contains("`tenant:get`"), "{err}");
    }

    #[test]
    fn a_route_sending_an_undeclared_query_parameter_fails() {
        let mut route = Operation::V1WorkflowRunList.route();
        route.query = &["since", "sinse"];
        let err = vendored().check_routes(&[route]).unwrap_err();
        assert!(err.contains("`sinse`"), "{err}");
    }

    #[test]
    fn a_route_leaving_out_a_required_query_parameter_fails() {
        let mut route = Operation::V1WorkflowRunList.route();
        route.query = &["only_tasks", "limit"];
        let err = vendored().check_routes(&[route]).unwrap_err();
        assert!(err.contains("requires query parameter `since`"), "{err}");
    }

    #[test]
    fn a_route_expecting_the_wrong_schema_fails() {
        let mut route = Operation::V1TaskCancel.route();
        route.response = Some("V1ReplayedTasks");
        let err = vendored().check_routes(&[route]).unwrap_err();
        assert!(err.contains("V1CancelledTasks"), "{err}");

        let mut route = Operation::V1TaskCancel.route();
        route.body = None;
        let err = vendored().check_routes(&[route]).unwrap_err();
        assert!(err.contains("V1CancelTaskRequest"), "{err}");
    }

    #[test]
    fn a_route_expecting_the_wrong_success_status_fails() {
        let mut route = Operation::WorkflowCronDelete.route();
        route.success = 200;
        let err = vendored().check_routes(&[route]).unwrap_err();
        assert!(err.contains("no `200` response"), "{err}");
    }

    #[test]
    fn a_dangling_ref_is_reported_with_its_file_and_target() {
        let dir = tempfile::tempdir().unwrap();
        fs::write(
            dir.path().join("openapi.yaml"),
            "paths:\n  /a:\n    $ref: \"./paths/a.yaml#/Missing\"\n",
        )
        .unwrap();
        fs::create_dir_all(dir.path().join("paths")).unwrap();
        fs::write(dir.path().join("paths/a.yaml"), "Present:\n  get: {}\n").unwrap();

        let err = Spec::new(dir.path()).check_all_refs().unwrap_err();
        assert!(err.contains("openapi.yaml"), "{err}");
        assert!(err.contains("Missing"), "{err}");
    }

    #[test]
    fn refs_resolve_across_files_and_parent_directories() {
        let dir = tempfile::tempdir().unwrap();
        fs::create_dir_all(dir.path().join("paths/v1")).unwrap();
        fs::create_dir_all(dir.path().join("components")).unwrap();
        fs::write(
            dir.path().join("openapi.yaml"),
            "paths:\n  /a:\n    $ref: \"./paths/v1/a.yaml#/A\"\n",
        )
        .unwrap();
        fs::write(
            dir.path().join("paths/v1/a.yaml"),
            "A:\n  get:\n    responses:\n      \"200\":\n        content:\n          application/json:\n            schema:\n              $ref: \"../../components/s.yaml#/Thing\"\n",
        )
        .unwrap();
        fs::write(
            dir.path().join("components/s.yaml"),
            "Thing:\n  type: object\n",
        )
        .unwrap();

        assert_eq!(Spec::new(dir.path()).check_all_refs().unwrap(), 2);
    }
}
