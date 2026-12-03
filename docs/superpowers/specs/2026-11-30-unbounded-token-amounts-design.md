# Unbounded Token Amounts — Design

**Status:** Draft for user review  
**Date:** 2026-11-30

## Intent

Remove application-level amount ceilings from the bot’s in-game token economy while preserving exact balances, histories, wagers, and payouts at arbitrary practical magnitudes. In this repository, “tokens” are the existing integer credits managed by `Credits`, not Telegram/API tokens.

The feature must keep non-token numeric arguments and their limits unchanged, accept scientific notation for exact whole-token amounts, support `all` where it has meaningful wallet/stack semantics, and migrate the existing production SQLite database without losing data. Feature development will use offline pytest/TDD; running the live Telegram bot is not required.

## User-facing contract

### Token amount inputs

The following are token amount inputs and must not be constrained by `MAX_INT` or their current command-specific caps:

- `/bet <type> <amount>`
- `/gift <user> <amount>`
- `/steal <user> <amount>`
- `/poker <buy-in>` and `/tournament <type> <buy-in>`
- Roulette tournament chat wagers and poker custom raises

Token-specific parsing will be separated from the generic integer parser. Generic non-token numbers retain `MAX_INT` and their existing command-specific validation. Token amounts remain positive whole credits; zero and negative amounts remain invalid. If `all` resolves to a zero balance or stack, reject it rather than treating it as a zero-value amount. Existing wallet, target-balance, self-transfer, steal-quota, and game-stack rules remain in force.

Integer notation and scientific notation are accepted when the exact result is a whole number. For example, `1e10` and `1.5e5` are valid; inputs that resolve to fractional tokens are rejected. Credit balances and calculations remain integers—`Decimal` is not used as the monetary storage or arithmetic type.

The token-only parser/serializer must support large values without changing Python’s process-wide integer-string safety setting. Exponent inputs are exact; actual processing remains subject to available memory and CPU.

### `all` semantics

- `/gift <user> all`: transfer the sender’s full current credit balance.
- `/bet <type> all`: wager the sender’s full available balance.
- `/poker all` and `/tournament <type> all`: use the host’s full current balance as the buy-in.
- Roulette tournament `bet <type> all`: wager the player’s remaining tournament chips.
- `/steal <user> all` remains unsupported. Requesting the target’s entire balance has zero success probability under the existing steal-probability rule.

### Display

Token displays below `1e9` remain full decimal integers. Displays at or above `1e9` use scientific notation and preserve all significant digits while the output fits Telegram’s 4,096-character message limit. If the exact scientific mantissa would exceed that limit, display a rounded three-significant-digit value. Display rounding never changes the exact stored amount or any calculation.

## Numeric and persistence design

Python arbitrary-precision `int` is the in-memory token type. SQLite values are serialized to canonical base-10 strings before binding and parsed back to Python integers when arithmetic is needed. The global `MAX_INT` policy remains in place for all non-token integer parsing.

The two persisted monetary fields are:

- `credits.credits`
- `credit_history.credit_change`

Both become SQLite `TEXT`. Numeric sorting, absolute-value handling, and aggregation must use Python integers rather than lexical string order, SQLite numeric coercion, or fixed-width pandas integer operations. Credit leaderboards, bet/steal history reporting, and other history consumers must continue to produce numerically correct results.

Any calculation that scales with an entered token amount or token stack must avoid lossy float conversion. Use exact integer/rational calculations and preserve current rounding behavior for percentage effects, tournament payouts, poker sizing, and similar money math. The steal probability formula must remain equivalent while safely handling arbitrary-size numerator and denominator values.

Fixed daily, quiz, holiday, and event reward rules are not changed. Their balance updates and credit-history writes must, however, remain compatible with arbitrary-size balances. Non-token numeric inputs—including periods/date ranges, message counts, Bible/Koran indexes, Cwel values, tournament rounds/wait, and media parameters—are explicitly out of scope; their existing limits remain unchanged.

## Existing SQLite migration and rollout

The current schema declares both monetary columns as `INTEGER`. `CREATE TABLE IF NOT EXISTS` does not change the type of an already-existing table, and SQLite integer values are limited to signed 64-bit. A schema declaration change alone is therefore insufficient.

Use Alembic for migration versioning, with the existing production schema treated as revision `0001` and this feature as revision `0002`:

1. `0001` is the baseline for the schema already deployed. An unversioned existing database is advanced from that baseline to `0002` by Alembic.
2. `0002` rebuilds `credits` and `credit_history` with the token amount columns declared `TEXT`, preserving every existing row, primary/unique constraint, index, and amount as exact base-10 text.
3. `DB` runs Alembic automatically before opening its normal connection. The bot and ETL share a SQLite file, so startup migration uses a shared file lock; only the first process backs up and applies pending revisions, while the other waits and then observes the database at head.
4. Before applying a pending revision, make a timestamped SQLite backup. If migration fails, abort startup and retain the backup; do not continue with an incompatible schema.
5. Fresh databases are created with `TEXT` columns by `schema.sql`; Alembic’s `0002` checks for already-current column types and remains safe to run.

The migration must be repeat-safe through Alembic’s revision tracking and the startup lock. Development tests use temporary databases with the legacy integer schema, exercise repeated/concurrent startup attempts, and verify backups and rows; no development or test step runs against production data.

## TDD and verification

Add tests before implementation for:

- Token-specific parsing above `MAX_INT` and beyond signed 64-bit; integer and scientific notation; rejection of fractional, zero, and negative amounts; and unchanged non-token limits.
- The confirmed `all` behavior and retained insufficiency/stack validations.
- Exact large-value transfers, roulette multipliers, steal effects/probability, tournament and poker payouts, and amount leaderboard ordering/aggregation.
- Migration of a legacy integer database, preservation of rows and indexes, repeat execution, rollback on failure, and storage/reload of values beyond signed 64-bit.
- Display threshold at `1e9`, exact scientific notation for ordinary large amounts, and three-significant-digit output when the exact mantissa cannot fit in a Telegram message.

Run the focused tests and then the full offline suite with the existing test-only environment workaround:

```bash
BOT_CHAT_THREAD_ID=0 ./.venv/Scripts/python.exe -m pytest
```

The live Telegram bot is not part of the test requirement. Production startup automatically applies pending migrations under the shared lock after making a SQLite backup; development tests use temporary databases only.
