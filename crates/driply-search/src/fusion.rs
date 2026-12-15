//! Reciprocal rank fusion (DRIP-006): combine ranked lists without comparing their
//! scores, which are on unrelated scales (BM25 against cosine similarity).

use std::collections::HashMap;

#[derive(Debug, Clone, PartialEq)]
pub struct Fused<K> {
    pub key: K,
    /// Sum over the lists of `1 / (k + rank)`, rank starting at 1.
    pub score: f32,
    /// Rank (from 1) in each input list, in the order the lists were given.
    pub ranks: Vec<Option<usize>>,
}

/// Fuse ranked lists, best first in each. A key should appear at most once per list;
/// if it repeats, its best rank counts. The result is ordered by fused score, then by
/// key, so equal inputs always give equal output.
pub fn reciprocal_rank_fusion<K: Clone + Eq + std::hash::Hash + Ord>(lists: &[Vec<K>], k: f32) -> Vec<Fused<K>> {
    let mut by_key: HashMap<&K, Vec<Option<usize>>> = HashMap::new();
    for (n, list) in lists.iter().enumerate() {
        for (rank, key) in list.iter().enumerate() {
            let ranks = by_key.entry(key).or_insert_with(|| vec![None; lists.len()]);
            if ranks[n].is_none() {
                ranks[n] = Some(rank + 1);
            }
        }
    }
    let mut out: Vec<Fused<K>> = by_key
        .into_iter()
        .map(|(key, ranks)| {
            let score = ranks.iter().flatten().map(|r| 1.0 / (k + *r as f32)).sum();
            Fused { key: key.clone(), score, ranks }
        })
        .collect();
    out.sort_by(|a, b| b.score.total_cmp(&a.score).then_with(|| a.key.cmp(&b.key)));
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fusion_rewards_agreement_and_is_deterministic() {
        let a = vec!["x", "y", "z"];
        let b = vec!["y", "w", "x"];
        let fused = reciprocal_rank_fusion(&[a.clone(), b.clone()], 60.0);
        let order: Vec<&str> = fused.iter().map(|f| f.key).collect();
        // y: 1/62 + 1/61, x: 1/61 + 1/63, w: 1/62, z: 1/63
        assert_eq!(order, ["y", "x", "w", "z"]);
        assert_eq!(fused[0].ranks, [Some(2), Some(1)]);
        assert_eq!(fused[2].ranks, [None, Some(2)]);
        assert!((fused[0].score - (1.0 / 62.0 + 1.0 / 61.0)).abs() < 1e-6);
        assert_eq!(fused, reciprocal_rank_fusion(&[a, b], 60.0));
        // One list: the order is unchanged.
        let single = reciprocal_rank_fusion(&[vec![3, 1, 2]], 60.0);
        assert_eq!(single.iter().map(|f| f.key).collect::<Vec<_>>(), [3, 1, 2]);
        // Ties are broken by key.
        let tie = reciprocal_rank_fusion(&[vec!["b"], vec!["a"]], 60.0);
        assert_eq!(tie.iter().map(|f| f.key).collect::<Vec<_>>(), ["a", "b"]);
        assert!(reciprocal_rank_fusion::<u8>(&[], 60.0).is_empty());
    }
}
