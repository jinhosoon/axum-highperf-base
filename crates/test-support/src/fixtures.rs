/// Milestone 1 실제 arXiv 100k 데이터셋에서 추출한 원문 논문 5건 (`0704.0001`, `0704.0002`, `0704.0007`, `0704.0010`, `0704.0034`)
pub const REAL_ARXIV_PAPERS: [(&str, &str); 5] = [
    (
        "Calculation of prompt diphoton production cross sections at Tevatron and LHC energies",
        "A fully differential calculation in perturbative quantum chromodynamics is presented for the production of massive photon pairs at hadron colliders. All next-to-leading order perturbative contributions from quark-antiquark, gluon-(anti)quark, and gluon-gluon subprocesses are included, as well as all-orders resummation of initial-state gluon radiation valid at next-to-next-to-leading logarithmic accuracy. The region of phase space is specified in which the calculation is most reliable. Good agreement is demonstrated with data from the Fermilab Tevatron, and predictions are made for more detailed tests with CDF and DO data. Predictions are shown for distributions of diphoton pairs produced at the energy of the Large Hadron Collider (LHC). Distributions of the diphoton pairs from the decay of a Higgs boson are contrasted with those produced from QCD processes at the LHC, showing that enhanced sensitivity to the signal can be obtained with judicious selection of events.",
    ),
    (
        "Sparsity-certifying Graph Decompositions",
        "We describe a new algorithm, the $(k,\\ell)$-pebble game with colors, and use it obtain a characterization of the family of $(k,\\ell)$-sparse graphs and algorithmic solutions to a family of problems concerning tree decompositions of graphs. Special instances of sparse graphs appear in rigidity theory and have received increased attention in recent years. In particular, our colored pebbles generalize and strengthen the previous results of Lee and Streinu and give a new proof of the Tutte-Nash-Williams characterization of arboricity. We also present a new decomposition that certifies sparsity based on the $(k,\\ell)$-pebble game with colors. Our work also exposes connections between pebble game algorithms and previous sparse graph algorithms by Gabow, Gabow and Westermann and Hendrickson.",
    ),
    (
        "Polymer Quantum Mechanics and its Continuum Limit",
        "A rather non-standard quantum representation of the canonical commutation relations of quantum mechanics systems, known as the polymer representation has gained some attention in recent years, due to its possible relation with Planck scale physics. In particular, this approach has been followed in a symmetric sector of loop quantum cosmology. Here we explore different aspects of the relation between the ordinary Schroedinger theory and the polymer description. The paper has two parts. In the first one, we derive the polymer quantum mechanics starting from the ordinary Schroedinger theory and show that the polymer description arises as an appropriate limit. In the second part we consider the continuum limit of this theory, namely, the reverse process in which one starts from the discrete theory and tries to recover back the ordinary Schroedinger quantum mechanics. We consider several examples of interest, including the harmonic oscillator, the free particle and a simple cosmological model.",
    ),
    (
        "Partial cubes: structures, characterizations, and constructions",
        "Partial cubes are isometric subgraphs of hypercubes. Structures on a graph defined by means of semicubes, and Djokovi\\'{c}'s and Winkler's relations play an important role in the theory of partial cubes. These structures are employed in the paper to characterize bipartite graphs and partial cubes of arbitrary dimension. New characterizations are established and new proofs of some known results are given. The operations of Cartesian product and pasting, and expansion and contraction processes are utilized in the paper to construct new partial cubes from old ones. In particular, the isometric and lattice dimensions of finite partial cubes obtained by means of these operations are calculated.",
    ),
    (
        "Origin of adaptive mutants: a quantum measurement?",
        "This is a supplement to the paper arXiv:q-bio/0701050, containing the text of correspondence sent to Nature in 1990.",
    ),
];

fn push_json_escaped(out: &mut String, s: &str) {
    out.push('"');
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                use std::fmt::Write;
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

/// Formats one paper JSONL record with a JSON array of categories (`["hep-ph", ...]`).
pub fn paper_jsonl_line(arxiv_id: &str, categories: &[&str], title: &str, content: &str) -> String {
    let mut cats = String::from("[");
    for (i, c) in categories.iter().enumerate() {
        if i > 0 {
            cats.push(',');
        }
        push_json_escaped(&mut cats, c);
    }
    cats.push(']');
    format_paper_record(arxiv_id, &cats, title, content)
}

/// Formats one paper JSONL record with a raw string `categories` field (e.g. `"['hep-ph']"`).
pub fn paper_jsonl_line_raw_categories(
    arxiv_id: &str,
    categories: &str,
    title: &str,
    content: &str,
) -> String {
    let mut cats = String::new();
    push_json_escaped(&mut cats, categories);
    format_paper_record(arxiv_id, &cats, title, content)
}

fn format_paper_record(
    arxiv_id: &str,
    categories_json: &str,
    title: &str,
    content: &str,
) -> String {
    let mut out = String::with_capacity(arxiv_id.len() + categories_json.len() + title.len() + content.len() + 64);
    out.push_str("{\"arxiv_id\":");
    push_json_escaped(&mut out, arxiv_id);
    out.push_str(",\"categories\":");
    out.push_str(categories_json);
    out.push_str(",\"title\":");
    push_json_escaped(&mut out, title);
    out.push_str(",\"content\":");
    push_json_escaped(&mut out, content);
    out.push('}');
    out
}

/// Builds `count` JSONL lines from [`REAL_ARXIV_PAPERS`] with sequential IDs `0704.0001..`.
pub fn fixture_paper_lines(count: usize, categories: &[&str]) -> Vec<String> {
    REAL_ARXIV_PAPERS
        .iter()
        .take(count)
        .enumerate()
        .map(|(i, (title, content))| {
            paper_jsonl_line(&format!("0704.000{}", i + 1), categories, title, content)
        })
        .collect()
}
