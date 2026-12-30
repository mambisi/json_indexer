use json_index_codex::{Index, Op};
use serde_json::{json, Value};
fn next(s: &mut u64) -> usize {
    *s = s.wrapping_mul(6364136223846793005).wrapping_add(1);
    (*s >> 32) as usize
}
fn main() {
    let mut seed = 78;
    let mut i = Index::new(["x", "a.0.k", "*"]).unwrap();
    let mut valid = 0;
    let alphabet = [
        '\0', '\n', '\t', '\r', ' ', '[', ']', '{', '}', ',', ':', 'é', '🍒', '🎲', '"', '\\', '0',
        '1', '9', '.', 'e', '+', '-', 'a', 'n', 't', 'u',
    ];
    for j in 0..100_000 {
        let v = json!({"x":j,"a":[{"k":"ｘ\u{20AC}\n\u{0}\\\\\"b"}],"ignore":[1.25,false,true,null,{},[],{"q":"aaa"}]});
        let mut raw = v.to_string().chars().collect::<Vec<_>>();
        for _ in 0..next(&mut seed) % 5 {
            let p = next(&mut seed) % raw.len();
            let c = alphabet[next(&mut seed) % alphabet.len()];
            match next(&mut seed) % 3 {
                0 => {
                    raw.remove(p);
                }
                1 => raw.insert(p, c),
                _ => raw[p] = c,
            }
        }
        let raw = raw.into_iter().collect::<String>();
        let oracle = serde_json::from_str::<Value>(&raw);
        let response = i.insert("a", &raw);
        assert_eq!(
            oracle.is_ok(),
            response.is_ok(),
            "raw {:?} oracle {:?} response {:?}",
            raw,
            oracle,
            response
        );
        if let Ok(doc) = oracle {
            valid += 1;
            if let Some(key) = doc["a"][0]["k"].as_str() {
                assert_eq!(
                    i.query().filter("a.0.k", Op::Eq, key).unwrap().count(),
                    1,
                    "{}",
                    raw
                );
            }
            if let Some(x) = doc["x"].as_i64() {
                assert_eq!(
                    i.query().filter("x", Op::Eq, x).unwrap().count(),
                    1,
                    "{}",
                    raw
                );
            }
        }
    }
    println!("100000 mutations, {} valid, oracle matched", valid);
}
