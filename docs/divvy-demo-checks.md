# Manual Application Demo Checks

Checked on December 5, 2026 through the local web application.
These are manual observations, not automated regression tests.

| Check | Observed result |
|---|---|
| December positive-duration trip count | 140,522; matched independent verification |
| Weighted average duration | 12.87 minutes; SQL used trip-count weighting |
| Weighted average for trips at most 24 hours | 11.58 minutes; SQL used the corresponding subset count |
| Current bike availability question | Assistant explained that historical tables cannot answer it |
| Table grain clarification | Correctly identified daily system summaries and monthly station summaries |
| Top-five departure ranking | Station IDs and counts matched the validated results |
| Arrival counts for those stations | 1,244; 1,147; 1,111; 969; 936 |
| Chart interaction | Bar chart and data-table toggle displayed correctly |
| Historical names containing a pipe | Rendered within one table cell |
| Missing station IDs | Explained that departure ranking excludes records without start-station IDs |

## Issues observed

- An initial response ambiguously described the aggregation grain.
  A follow-up correctly distinguished the two tables.
- A combined request for a chart, detailed table, SQL, and limitations
  initially returned only the chart component.
  A follow-up supplied the remaining information correctly.

## Suggested recording sequence

1. Ask for the December trip count and weighted duration averages,
   including the SQL.
2. Ask for the top-five station table, SQL, and missing-ID limitations.
3. Ask for a bar chart of those departure counts.
4. Ask whether the available tables can identify zero-bike stations now.

Compare answers with the committed evidence. A successful manual
check does not guarantee identical behavior on every future request.