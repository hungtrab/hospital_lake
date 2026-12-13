// Pure helpers of the overview page: which days to show and how the present compares with the past.

/** Days shown per range; 'all' shows the whole history. */
export const RANGES = {weeks: 56, months: 183, all: Infinity};
const YEAR = 364;  // 52 weeks: the same weekday a year before, so weekends line up

export const shown = (rows, range) => rows.slice(-Math.min(rows.length, RANGES[range] ?? RANGES.weeks));

/** The mean of the last n values; null until n values are known. */
export const smooth = (values, n = 7) => values.map((_, i) => {
  if (i < n - 1) return null;
  const part = values.slice(i - n + 1, i + 1);
  return part.some(v => v == null) ? null : part.reduce((s, v) => s + v, 0) / n;
});

const shift = (text, days) => new Date(Date.parse(text.slice(0, 10)) - days * 864e5).toISOString().slice(0, 10);

/** For every row, the row of the same weekday 52 weeks before, or null. */
export const yearBefore = rows => {
  const byDay = new Map(rows.map(r => [r.day.slice(0, 10), r]));
  return rows.map(r => byDay.get(shift(r.day, YEAR)) ?? null);
};

/** The change from before to now as a signed percentage, or null when there is nothing to compare with. */
export const change = (now, before) => {
  if (now == null || !before) return null;
  const value = 100 * (now - before) / before;
  return `${value < 0 ? '−' : '+'}${Math.abs(value).toFixed(1)}%`;
};

/** The sum of one figure over the last seven whole days, and over the same seven days a year before (null if unknown). */
export const lastWeek = (rows, key) => {
  const week = rows.slice(-7), byDay = new Map(rows.map(r => [r.day.slice(0, 10), r]));
  const past = week.map(r => byDay.get(shift(r.day, YEAR)));
  return {now: week.reduce((s, r) => s + r[key], 0), before: past.every(Boolean) ? past.reduce((s, r) => s + r[key], 0) : null};
};
