/*
 *  Licensed to the Apache Software Foundation (ASF) under one
 *  or more contributor license agreements.  See the NOTICE file
 *  distributed with this work for additional information
 *  regarding copyright ownership.  The ASF licenses this file
 *  to you under the Apache License, Version 2.0 (the
 *  "License"); you may not use this file except in compliance
 *  with the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing,
 *  software distributed under the License is distributed on an
 *  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 *  KIND, either express or implied.  See the License for the
 *  specific language governing permissions and limitations
 *  under the License.
 */

/**
 * @fileoverview Ranks names that are close to a given name, for "did you mean" suggestions.
 */

const MAX_SUGGESTIONS = 3;

function withoutSeparators(name: string): string {
  return name.toLowerCase().replace(/[_\-\s.]/g, '');
}

/** Damerau-Levenshtein distance (optimal string alignment: adjacent transpositions count as one edit). */
function editDistance(a: string, b: string): number {
  const rows: number[][] = [];
  for (let i = 0; i <= a.length; i++) {
    const row: number[] = [i];
    for (let j = 1; j <= b.length; j++) {
      if (i === 0) {
        row.push(j);
        continue;
      }
      const previous = rows[i - 1]!;
      const cost = a[i - 1] === b[j - 1] ? 0 : 1;
      let best = Math.min(previous[j]! + 1, row[j - 1]! + 1, previous[j - 1]! + cost);
      if (i > 1 && j > 1 && a[i - 1] === b[j - 2] && a[i - 2] === b[j - 1]) {
        best = Math.min(best, rows[i - 2]![j - 2]! + 1);
      }
      row.push(best);
    }
    rows.push(row);
  }
  return rows[a.length]![b.length]!;
}

/**
 * Returns up to three candidates close to `name`, best first: equal ignoring case; equal after
 * ignoring case and separators (`serial_number` and `serialNumber`); within an edit distance of
 * max(1, floor(length / 3)) ignoring case, nearer first; one containing the other, the shorter
 * at least three characters long. Candidates of the same rank keep their given order.
 */
export function nearMatches(name: string, candidates: Iterable<string>): string[] {
  const lower = name.toLowerCase();
  const bare = withoutSeparators(name);
  const maxDistance = Math.max(1, Math.floor(name.length / 3));
  const ranked: { candidate: string; rank: number; distance: number; order: number }[] = [];
  let order = 0;
  for (const candidate of candidates) {
    order++;
    if (candidate === name) {
      continue;
    }
    const candidateLower = candidate.toLowerCase();
    let rank: number;
    let distance = 0;
    if (candidateLower === lower) {
      rank = 0;
    } else if (withoutSeparators(candidate) === bare) {
      rank = 1;
    } else if ((distance = editDistance(lower, candidateLower)) <= maxDistance) {
      rank = 2;
    } else if (
      Math.min(lower.length, candidateLower.length) >= 3 &&
      (lower.includes(candidateLower) || candidateLower.includes(lower))
    ) {
      rank = 3;
      distance = 0;
    } else {
      continue;
    }
    ranked.push({ candidate, rank, distance, order });
  }
  return ranked
    .sort((a, b) => a.rank - b.rank || a.distance - b.distance || a.order - b.order)
    .slice(0, MAX_SUGGESTIONS)
    .map(entry => entry.candidate);
}
