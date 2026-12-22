use indexmap::IndexMap;
use serde_json::{Map, Value};
use std::collections::HashSet;

fn schema_ref(value: &Value) -> Option<&str> {
    value
        .get("$ref")?
        .as_str()?
        .strip_prefix("#/components/schemas/")
}

fn dependencies(value: &Value, schemas: &IndexMap<String, Value>, refs: &mut HashSet<usize>) {
    if let Some(name) = schema_ref(value)
        && let Some(index) = schemas.get_index_of(name)
    {
        refs.insert(index);
    }
    match value {
        Value::Array(values) => {
            for item in values {
                dependencies(item, schemas, refs);
            }
        }
        Value::Object(object) => {
            for item in object.values() {
                dependencies(item, schemas, refs);
            }
        }
        _ => (),
    }
}

// Use discovery order for ties and cycles. Keep allOf subtypes next to their
// parent by scheduling their other prerequisites before the whole family.
pub(crate) fn ordered(mut schemas: IndexMap<String, Value>) -> Map<String, Value> {
    let count = schemas.len();
    let mut deps = vec![HashSet::new(); count];
    let mut parents = vec![None; count];
    for (i, schema) in schemas.values().enumerate() {
        dependencies(schema, &schemas, &mut deps[i]);
        deps[i].remove(&i);
        if let Some(items) = schema.get("allOf").and_then(Value::as_array) {
            let mut bases = items
                .iter()
                .filter_map(schema_ref)
                .filter_map(|s| schemas.get_index_of(s))
                .filter(|&j| j != i);
            if let (Some(base), None) = (bases.next(), bases.next()) {
                parents[i] = Some(base);
            }
        }
    }

    loop {
        let mut changed = false;
        for (i, parent) in parents.iter().enumerate() {
            if let Some(p) = *parent {
                for j in deps[i].clone() {
                    if j != p && parents[j] != Some(p) {
                        changed |= deps[p].insert(j);
                    }
                }
            }
        }
        if !changed {
            break;
        }
    }

    let mut output = Map::new();
    let mut done = vec![false; count];
    while output.len() < count {
        let ready = |&i: &usize| !done[i] && deps[i].iter().all(|&j| done[j]);
        let next = (0..count)
            .find(ready)
            .or_else(|| (0..count).find(|&i| !done[i]))
            .unwrap();
        done[next] = true;
        let (name, value) = schemas.get_index_mut(next).unwrap();
        output.insert(name.clone(), value.take());
        let mut families = vec![next];
        while let Some(parent) = families.pop() {
            let mut children = Vec::new();
            loop {
                let previous = children.len();
                for i in 0..count {
                    if parents[i] == Some(parent) && !done[i] && deps[i].iter().all(|&j| done[j]) {
                        done[i] = true;
                        children.push(i);
                        let (name, value) = schemas.get_index_mut(i).unwrap();
                        output.insert(name.clone(), value.take());
                    }
                }
                if children.len() == previous {
                    break;
                }
            }
            families.extend(children.into_iter().rev());
        }
    }
    output
}
