/**
 * Keeps Zod validation errors bounded, so a hostile request body cannot produce a huge 400
 * response or log line.
 */

import type { z } from 'zod';

/** At most this many validation issues are returned in an HTTP 400 body. */
export const MAX_RESPONSE_ISSUES = 20;
/** Per-issue caps, so one issue (e.g. hundreds of unrecognized keys) stays small. */
const MAX_MESSAGE_CHARS = 200;
const MAX_LISTED_KEYS = 20;

/** Shortens `text` to `max` characters, marking the cut with an ellipsis. */
const truncate = (text: string, max: number) => (text.length <= max ? text : `${text.slice(0, max)}…`);

/** A copy of the issue that is safe and small to serialize. */
function boundIssue(issue: z.core.$ZodIssue): Record<string, unknown> {
  const { message, path, ...rest } = issue as z.core.$ZodIssue & Record<string, unknown>;
  const bounded: Record<string, unknown> = {
    ...rest,
    path: path.map((p) => (typeof p === 'symbol' ? String(p) : p)),
    message: truncate(message, MAX_MESSAGE_CHARS),
  };
  if (Array.isArray(bounded['keys']) && bounded['keys'].length > MAX_LISTED_KEYS) {
    bounded['keys'] = bounded['keys'].slice(0, MAX_LISTED_KEYS);
    bounded['keysOmitted'] = (rest['keys'] as unknown[]).length - MAX_LISTED_KEYS;
  }
  // Nested issue trees (unions) are summarized by the top-level message only.
  delete bounded['errors'];
  return bounded;
}

/** The first `max` issues, each bounded, plus how many were left out. */
export function boundIssues(
  issues: readonly z.core.$ZodIssue[],
  max = MAX_RESPONSE_ISSUES,
): { issues: Array<Record<string, unknown>>; omitted: number } {
  return { issues: issues.slice(0, max).map(boundIssue), omitted: Math.max(0, issues.length - max) };
}

/** A one-line, length-capped summary for logs: "path: message; ... (+N more)". */
export function describeIssues(issues: readonly z.core.$ZodIssue[], maxIssues = 5, maxChars = 500): string {
  const parts = issues
    .slice(0, maxIssues)
    .map((i) => `${i.path.map(String).join('.') || '(root)'}: ${truncate(i.message, 120)}`);
  const more = issues.length > maxIssues ? ` (+${issues.length - maxIssues} more)` : '';
  return truncate(parts.join('; '), maxChars) + more;
}
