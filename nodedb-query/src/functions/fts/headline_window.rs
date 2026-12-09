// SPDX-License-Identifier: Apache-2.0

//! Window selection, short-word trimming, and match-range rendering for `ts_headline`.

use std::collections::HashSet;

use super::headline_options::HeadlineOptions;

/// A contiguous word token within the source document.
#[derive(Clone, Copy)]
pub(super) struct WordSpan {
    pub start: usize,
    pub end: usize,
    pub char_len: usize,
}

pub(super) fn tokenize_words(doc: &str) -> Vec<WordSpan> {
    let mut words = Vec::new();
    let mut in_word: Option<(usize, usize)> = None;
    for (idx, ch) in doc.char_indices() {
        if ch.is_alphanumeric() {
            match &mut in_word {
                Some((_, count)) => *count += 1,
                None => in_word = Some((idx, 1)),
            }
        } else if let Some((start, char_len)) = in_word.take() {
            words.push(WordSpan {
                start,
                end: idx,
                char_len,
            });
        }
    }
    if let Some((start, char_len)) = in_word {
        words.push(WordSpan {
            start,
            end: doc.len(),
            char_len,
        });
    }
    words
}

pub(super) fn merge_ranges(mut ranges: Vec<(usize, usize)>) -> Vec<(usize, usize)> {
    if ranges.is_empty() {
        return ranges;
    }
    ranges.sort_unstable();
    let mut merged = Vec::with_capacity(ranges.len());
    let mut current = ranges[0];
    for (start, end) in ranges.into_iter().skip(1) {
        if start <= current.1 {
            current.1 = current.1.max(end);
        } else {
            merged.push(current);
            current = (start, end);
        }
    }
    merged.push(current);
    merged
}

pub(super) fn highlight_no_match(doc: &str, opts: &HeadlineOptions) -> String {
    if opts.highlight_all {
        return doc.to_string();
    }
    let words = tokenize_words(doc);
    if words.len() <= opts.max_words {
        return doc.to_string();
    }
    let end = trim_trailing_short(
        &words,
        0,
        opts.max_words,
        opts.min_words,
        opts.short_word,
        &[],
    );
    render_slice(doc, words[0].start, words[end - 1].end, &[], opts)
}

pub(super) fn render_headline(
    doc: &str,
    words: &[WordSpan],
    hits: &[Vec<usize>],
    merged: &[(usize, usize)],
    opts: &HeadlineOptions,
) -> String {
    if opts.highlight_all {
        return render_slice(doc, 0, doc.len(), merged, opts);
    }
    if opts.max_fragments == 0 {
        if words.len() <= opts.max_words {
            return render_slice(doc, 0, doc.len(), merged, opts);
        }
        let occupied = vec![false; words.len()];
        let Some((s, e)) = best_window(words, hits, &occupied, opts) else {
            let end = trim_trailing_short(
                words,
                0,
                opts.max_words,
                opts.min_words,
                opts.short_word,
                hits,
            );
            return render_slice(doc, words[0].start, words[end - 1].end, merged, opts);
        };
        return render_slice(doc, words[s].start, words[e - 1].end, merged, opts);
    }

    let mut occupied = vec![false; words.len()];
    let mut fragments: Vec<(usize, usize)> = Vec::new();
    for _ in 0..opts.max_fragments {
        let Some((s, e)) = best_window(words, hits, &occupied, opts) else {
            break;
        };
        for flag in &mut occupied[s..e] {
            *flag = true;
        }
        fragments.push((s, e));
    }
    if fragments.is_empty() {
        return highlight_no_match(doc, opts);
    }
    fragments.sort_unstable_by_key(|&(s, _)| s);
    fragments
        .into_iter()
        .map(|(s, e)| render_slice(doc, words[s].start, words[e - 1].end, merged, opts))
        .collect::<Vec<_>>()
        .join(&opts.fragment_delimiter)
}

fn best_window(
    words: &[WordSpan],
    hits: &[Vec<usize>],
    occupied: &[bool],
    opts: &HeadlineOptions,
) -> Option<(usize, usize)> {
    let total = words.len();
    if total == 0 {
        return None;
    }
    let has_uncovered_match = (0..total).any(|i| !occupied[i] && !hits[i].is_empty());
    if !has_uncovered_match {
        return None;
    }

    let max_len = opts.max_words.min(total);
    let min_len = opts.min_words.min(total);
    let mut best_score: Option<(usize, usize, isize, isize)> = None;
    let mut best_range: Option<(usize, usize)> = None;
    let mut distinct = HashSet::new();

    for s in 0..total {
        if occupied[s] {
            continue;
        }
        let mut e = s;
        while e < total && e - s < max_len && !occupied[e] {
            e += 1;
        }
        if e == s || !hits[s..e].iter().any(|h| !h.is_empty()) {
            continue;
        }
        let (ts, te) = trim_window(words, s, e, min_len, opts.short_word, hits);
        distinct.clear();
        let mut match_count = 0usize;
        let mut first_m = None;
        let mut last_m = 0usize;
        for (idx, item) in hits.iter().enumerate().take(te).skip(ts) {
            if !item.is_empty() {
                match_count += 1;
                if first_m.is_none() {
                    first_m = Some(idx);
                }
                last_m = idx;
                for &t in item {
                    distinct.insert(t);
                }
            }
        }
        let span = first_m.map_or(usize::MAX, |fm| last_m - fm) as isize;
        let score = (distinct.len(), match_count, -span, -(ts as isize));
        if best_score.is_none_or(|cur| score > cur) {
            best_score = Some(score);
            best_range = Some((ts, te));
        }
    }
    best_range
}

fn trim_window(
    words: &[WordSpan],
    mut start: usize,
    mut end: usize,
    min_len: usize,
    short_word: usize,
    hits: &[Vec<usize>],
) -> (usize, usize) {
    while end - start > min_len && hits[start].is_empty() && words[start].char_len <= short_word {
        start += 1;
    }
    end = trim_trailing_short(words, start, end, min_len, short_word, hits);
    (start, end)
}

fn trim_trailing_short(
    words: &[WordSpan],
    start: usize,
    mut end: usize,
    min_len: usize,
    short_word: usize,
    hits: &[Vec<usize>],
) -> usize {
    while end - start > min_len
        && hits.get(end - 1).is_none_or(Vec::is_empty)
        && words[end - 1].char_len <= short_word
    {
        end -= 1;
    }
    end
}

fn render_slice(
    doc: &str,
    slice_start: usize,
    slice_end: usize,
    merged: &[(usize, usize)],
    opts: &HeadlineOptions,
) -> String {
    let mut out = String::with_capacity(slice_end.saturating_sub(slice_start) + 32);
    let mut cursor = slice_start;
    for &(ms, me) in merged {
        let cs = ms.max(slice_start);
        let ce = me.min(slice_end);
        if cs >= ce {
            continue;
        }
        if cs > cursor {
            out.push_str(&doc[cursor..cs]);
        }
        out.push_str(&opts.start_sel);
        out.push_str(&doc[cs..ce]);
        out.push_str(&opts.stop_sel);
        cursor = ce;
    }
    if cursor < slice_end {
        out.push_str(&doc[cursor..slice_end]);
    }
    out
}
