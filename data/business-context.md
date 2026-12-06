## What this application helps answer

Bike-share operations teams need to understand where trips concentrate, how activity changes across days, and which stations record more departures than arrivals.

Divvy Operations Lens lets users explore historical Chicago bike-share activity through natural-language questions, SQL-backed tables, and charts. It supports investigation and prioritization; it does not dispatch vehicles or prescribe how many bikes to move.

## What data is available

The current chat application queries two PostgreSQL summary tables derived from the public December 2025 Divvy trip file:

- Daily trip statistics, grouped by the date a trip started.
- Station activity, with departures, arrivals, and their difference.

The processing pipeline retains the original trip records and adds quality flags before producing these summaries. Trip timestamps without timezone information are interpreted as America/Chicago; this remains an explicit assumption.

The broader project also collects live station information and availability snapshots. Those observations are not yet connected to this chat application's query tools. The agent cannot tell you how many bikes are available now.

## How the metrics are defined

Daily trip counts include records in the supplied file that started in December 2025, have valid timestamps, and have positive duration. Trips with missing station codes or durations over 24 hours remain included.

Station departures are counted by start time. Station arrivals are counted by end time. Each endpoint must fall within December and have a station code.

A trip that started in November and ended in December can therefore contribute an arrival without contributing a departure.

Net outflow means recorded departures minus recorded arrivals:

- A positive value means more recorded departures.
- A negative value means more recorded arrivals.

It is not a measurement of inventory change, unmet demand, or the number of bikes that should be delivered.

## Why data coverage matters

Some trips have no start or end station code. They remain in daily trip counts but cannot be assigned to the missing endpoint's station.

As a result, station departure and arrival totals need not be equal. Differences may reflect missing endpoints and month boundaries, rather than bikes disappearing from the system.

The source is one monthly file. Without checking adjacent files, it cannot prove complete coverage of every trip crossing a month boundary.

Historical station names are preserved. Multiple names associated with one station code are displayed together rather than arbitrarily selecting one.

## What you can ask

- Which dates had the most or fewest recorded trips?
- Which stations had the most departures or total activity?
- Which stations had the largest net outflow or net inflow?
- What share of daily trips had usable start or end station codes?
- How much do unusually long trips affect average duration?
- What are the limits of using these results for operational decisions?

The available tables do not support rider-level analysis, routes, weather attribution, revenue analysis, or member-versus-casual comparisons.

## How answers are checked

The agent inspects the database schema and runs read-only SQL before reporting numerical findings. You can ask it to show the SQL behind an answer.

Before publication, the pipeline checks row counts and reconciles daily and station totals. The publication step compares every summary row and column with its PostgreSQL counterpart.

These checks establish consistency between processing stages. They do not establish that the source captures every real-world trip or that an observed pattern has a particular cause.