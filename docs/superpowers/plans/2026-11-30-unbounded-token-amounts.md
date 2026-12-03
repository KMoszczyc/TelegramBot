# Unbounded Token Amounts Implementation Plan

> **For agentic workers:** Execute this plan task-by-task inline. Use `superpowers:test-driven-development` for each implementation task and verify every targeted failure before changing production code.

**Goal:** Allow arbitrary practical integer token amounts across credit commands, games, SQLite persistence, and displays without relaxing limits for non-token numbers.

**Architecture:** Add a token-specific exact parser/storage/formatting module and route only token amount fields through it. Persist balances and history deltas as SQLite `TEXT`; use Alembic revisions `0001` and `0002`, applied automatically at startup under a shared file lock after a SQLite backup; convert to Python arbitrary-precision integers for arithmetic, sorting, and aggregation.

**Tech Stack:** Python 3.12, `decimal.Decimal` for exact scientific-notation parsing only, Python `int` for token math, SQLite, Alembic, SQLAlchemy, filelock, pandas, pytest/pytest-mock.

**Spec:** `docs/superpowers/specs/2026-11-30-unbounded-token-amounts-design.md`

## Global Constraints

- Token amounts remain positive whole credits; zero and negative amounts remain invalid.
- Token-specific parsing and serialization must support large values without changing Python’s process-wide integer-string safety setting.
- The global `MAX_INT` policy remains in place for all non-token integer parsing.
- Values below `1e9` display as full decimal integers; values at or above `1e9` display in scientific notation.
- If an exact scientific mantissa would exceed Telegram’s 4,096-character limit, display a rounded three-significant-digit value; stored and calculated values remain exact.
- Both persisted monetary columns become SQLite `TEXT`; use Alembic revision `0001` as the existing-schema baseline and revision `0002` for this change.
- Run Alembic automatically before normal DB initialization under a shared `filelock`; back up the SQLite file only when a migration is pending, and abort startup if migration fails.
- Never run the migration against production during development.
- Keep fixed daily, quiz, holiday, and event reward rules unchanged; keep all non-token numeric command limits unchanged.
- Do not commit unless the user explicitly requests it.

## Review Focus

1. **Very long plain integer / scientific token input:** must parse and serialize beyond Python’s default 4,300-digit conversion guard without changing that global guard. Pin in Task 1.
2. **Scientific notation that is fractional, non-finite, zero, or negative:** reject it with a token-specific validation error. Pin in Task 1.
3. **`all` when the wallet or tournament stack is empty:** reject instead of creating a zero-value transfer or wager. Pin in Tasks 1, 3, and 4.
4. **Legacy SQLite schema, repeated migration, or migration failure:** preserve all amounts/rows/indexes, be a no-op after success, and roll back on failure. Pin in Task 5.
5. **Large outputs and rounding carry at the display boundary:** preserve exact display where it fits, apply three significant digits only when the exact mantissa cannot fit, and never exceed Telegram’s message limit. Pin in Task 7.

---

## File map

- `src/core/token_amount.py` — token-only parsing, `all` sentinel/resolution, arbitrary-size decimal serialization, and display formatting.
- `src/config/enums.py`, `src/models/data/command_args.py`, `src/core/arg_parser.py` — add a typed token-amount argument path while leaving `POSITIVE_INT` unchanged.
- `src/commands/credit_commands.py`, `src/commands/tournament_commands.py` — apply token parsing to direct credit commands and buy-ins; retain unrelated `rounds`/`wait` parsing.
- `src/models/games/roulette.py`, `src/models/tournaments/roulette_tournament.py`, `src/models/tournaments/poker_tournament.py`, `src/models/tournaments/base_tournament.py`, `src/models/tournaments/poker_table_renderer.py` — use large token values safely in wagers, stacks, payouts, callback payloads, and game displays.
- `src/models/core/credits.py`, `src/models/db/db.py`, `src/models/db/schema.sql` — serialize token columns as strings, deserialize to Python integers, and keep history/leaderboards exact.
- `alembic.ini`, `migrations/env.py`, `migrations/versions/0001_existing_schema.py`, `migrations/versions/0002_token_amounts_text.py` — Alembic version history from the existing-schema baseline through the token `TEXT` change.
- `src/models/db/migration_runner.py`, `src/scripts/migrate_token_amounts.py` — serialized automatic startup upgrades and pre-upgrade SQLite backup.
- `requirements.txt` — add Alembic and filelock for standard revisions and cross-process startup serialization.
- `test/core/test_token_amount.py`, `test/core/test_arg_parser_token_amount.py`, `test/commands/test_credit_commands.py`, existing tournament tests, and new DB migration tests — red/green coverage at parser, command, game, persistence, and presentation boundaries.
- `data/misc/commands.txt`, `README.md`, `.github/workflows/python-app.yml` — document token syntax and automatic Alembic startup migration; give CI the test-only `BOT_CHAT_THREAD_ID=0` required for collection.

### Task 1: Add exact token amount primitives

**Files:**
- Create: `src/core/token_amount.py`
- Create: `test/core/test_token_amount.py`

**Interfaces:**
- `TokenAmountAll` — enum sentinel with `ALL = "all"`.
- `TokenAmountInput = int | TokenAmountAll`.
- `parse_token_amount(raw: str, *, allow_all: bool = False) -> TokenAmountInput` — accept decimal integer notation or exact scientific notation; reject non-finite/fractional/zero/negative values and reject `all` unless enabled.
- `resolve_token_amount(value: TokenAmountInput, *, all_amount: int | None = None) -> int` — resolve `ALL` to the supplied wallet/stack amount and reject a zero/absent amount.
- `token_amount_to_storage(value: int) -> str` and `token_amount_from_storage(value: str | int) -> int` — exact, sign-preserving conversion that does not use Python’s guarded large `int`/`str` conversion for token values.
- `format_token_amount(value: int) -> str` — implement the approved `1e9` display threshold and three-significant-digit overflow display rule.

- [ ] **Step 1: Write failing primitive tests**

```python
@pytest.mark.parametrize(("raw", "expected"), [("1e10", 10**10), ("1.5e5", 150_000), ("1.5e1", 15)])
def test_parse_exact_scientific_whole_tokens(raw, expected):
    assert parse_token_amount(raw) == expected

@pytest.mark.parametrize("raw", ["0", "-1", "1.5", "1e-1", "NaN", "Infinity"])
def test_reject_invalid_token_amounts(raw):
    with pytest.raises(ValueError):
        parse_token_amount(raw)
```

Also test `ALL` allowed/forbidden, `ALL` with an empty balance, round-tripping a 5,000-digit amount through the string helpers, and exact display at `999_999_999`, `1_000_000_000`, and `1_234_567_890`.

- [ ] **Step 2: Run the new tests and confirm failure**

Run: `BOT_CHAT_THREAD_ID=0 ./.venv/Scripts/python.exe -m pytest test/core/test_token_amount.py -q`  
Expected: collection fails because `src.core.token_amount` does not exist.

- [ ] **Step 3: Implement the token-only conversion functions**

Use a strict decimal/scientific syntax check, `Decimal` to parse the scientific value exactly, and an integer-integrality check before conversion. Use chunked base-10 conversion for very long plain integer input and string serialization; do not call `sys.set_int_max_str_digits` or change the process-wide setting. For signed storage values, parse an optional leading minus and retain exact sign.

- [ ] **Step 4: Run tests and verify the helper contract**

Run: `BOT_CHAT_THREAD_ID=0 ./.venv/Scripts/python.exe -m pytest test/core/test_token_amount.py -q`  
Expected: all helper tests pass, including values with more than 4,300 digits.

### Task 2: Add token-specific argument parsing

**Files:**
- Modify: `src/config/enums.py:40-50`
- Modify: `src/models/data/command_args.py:6-46`
- Modify: `src/core/arg_parser.py:143-165`
- Create: `test/core/test_arg_parser_token_amount.py`

**Interfaces:**
- Add `ArgType.TOKEN_AMOUNT`.
- Add `CommandArgs.allow_all_amount: bool = False`.
- Widen `CommandArgs.number` to `int | TokenAmountAll | None`.
- For `TOKEN_AMOUNT`, `ArgParser.parse_arg` calls `parse_token_amount`, stores the returned value in `command_args.number`, and adds any `ValueError` message to the normal error list. It must not apply `max_number` or `MAX_INT`.

- [ ] **Step 1: Write failing parser integration tests**

```python
def test_token_arg_bypasses_max_int_and_command_max():
    args = CommandArgs(args=["1e10"], expected_args=[ArgType.TOKEN_AMOUNT], max_number=100)
    parsed = ArgParser.parse_args(pd.DataFrame(), args)
    assert parsed.error == ""
    assert parsed.number == 10**10


def test_generic_positive_int_still_obeys_max_int():
    args = CommandArgs(args=["2147483648"], expected_args=[ArgType.POSITIVE_INT])
    assert ArgParser.parse_args(pd.DataFrame(), args).error
```

Add cases showing `all` parses only when `allow_all_amount=True`.

- [ ] **Step 2: Run the new parser tests and confirm failure**

Run: `BOT_CHAT_THREAD_ID=0 ./.venv/Scripts/python.exe -m pytest test/core/test_arg_parser_token_amount.py -q`  
Expected: `ArgType.TOKEN_AMOUNT` and the token parser branch are missing.

- [ ] **Step 3: Implement the token argument branch**

Add the enum value, field, and branch in `ArgParser.parse_arg`. Leave `ArgParser.parse_int`, `parse_number`, and all existing `POSITIVE_INT` call sites unchanged.

- [ ] **Step 4: Run parser regression tests**

Run: `BOT_CHAT_THREAD_ID=0 ./.venv/Scripts/python.exe -m pytest test/core/test_arg_parser_token_amount.py test/core/core_utils_test.py -q`  
Expected: token-specific cases pass and existing integer/period tests retain their current results.

### Task 3: Convert direct credit commands

**Files:**
- Modify: `src/commands/credit_commands.py:106-209`
- Modify: `test/commands/test_credit_commands.py`

**Interfaces:**
- `/bet`, `/gift`, and `/steal` use `ArgType.TOKEN_AMOUNT`.
- `/bet` and `/gift` set `allow_all_amount=True`; `/steal` leaves it false.
- Resolve `TokenAmountAll.ALL` against the bettor/gifter’s current balance before invoking the existing model methods.

- [ ] **Step 1: Write failing handler tests**

Add async tests that call `cmd_bet` with `context.args = ["green", "all"]` and a wallet above 10,000,000, call `cmd_gift_credits` with `context.args = ["B", "all"]`, and call `cmd_steal_credits` with an amount above 10,000,000. Mock `asyncio.sleep`, `core_utils.send_message`, and the roulette/model operations; assert the exact Python integer amount passed downstream. Assert `/steal ... all` reports an argument error and does not transfer credits.

- [ ] **Step 2: Run the focused handler tests and confirm failure**

Run: `BOT_CHAT_THREAD_ID=0 ./.venv/Scripts/python.exe -m pytest test/commands/test_credit_commands.py -k 'token_amount or all_amount or unbounded' -q`  
Expected: current command argument types reject `all` and values over the parser/command caps.

- [ ] **Step 3: Remove only monetary caps and resolve `all`**

Switch the three handlers to `TOKEN_AMOUNT`, remove their `max_number=10_000_000`, and resolve allowed `ALL` values through `resolve_token_amount`. Keep self-gifting, insufficient-balance checks, target-balance checks, steal probability, and daily quotas unchanged.

- [ ] **Step 4: Run direct-credit and parser regression tests**

Run: `BOT_CHAT_THREAD_ID=0 ./.venv/Scripts/python.exe -m pytest test/commands/test_credit_commands.py test/core/test_arg_parser_token_amount.py -q`  
Expected: direct token amounts above the old cap pass; steal `all` and non-token limits remain rejected.

### Task 4: Convert tournament buy-ins and in-game wagers

**Files:**
- Modify: `src/commands/tournament_commands.py:86-133,694-715,840-855`
- Modify: `src/models/tournaments/roulette_tournament.py:29-65`
- Modify: `src/models/tournaments/poker_tournament.py:282-306,1035-1044`
- Modify: `test/commands/test_credit_commands.py`
- Modify: `test/models/tournaments/test_roulette_tournament.py`
- Modify: `test/models/tournaments/test_poker_tournament.py`

**Interfaces:**
- `/poker` and `/tournament` parse their buy-in as a token amount, allow `all`, and resolve it against the host wallet. Their named `--rounds` and `--wait` arguments remain `POSITIVE_INT` with existing clamps.
- Roulette tournament chat bets parse exact token amounts and resolve `all` against the player’s remaining tournament stack.
- Poker custom typed raises accept exact integer/scientific token notation. Poker’s existing `ALL_IN` action remains the way to go all-in; custom raise text `all` is not added.
- Preset poker raise callbacks contain only short keys (`min`, `half_pot`, `pot`); the callback handler resolves a key against the current tournament state rather than embedding an arbitrary-size amount in Telegram callback data.

- [ ] **Step 1: Write failing tournament tests**

Test `/poker all` and `/tournament roulette 1e10` with sufficient balances; test `--rounds 50 --wait 300` still parses and larger values retain their current clamps. Test roulette chat input `bet green all` uses exactly the remaining stack and `bet red 1.5e5` stores the exact amount. Test a poker chat raise of `1e10` reaches `process_action` unchanged. Test generated preset callback data stays within Telegram’s 64-byte callback-data limit for a huge stack.

- [ ] **Step 2: Run focused tests and confirm failure**

Run: `BOT_CHAT_THREAD_ID=0 ./.venv/Scripts/python.exe -m pytest test/commands/test_credit_commands.py test/models/tournaments/test_roulette_tournament.py test/models/tournaments/test_poker_tournament.py -k 'all_amount or token_amount or callback' -q`  
Expected: buy-in caps/parser failures, raw `int` parsing failures, or overlong numeric callback payloads.

- [ ] **Step 3: Implement the tournament token paths**

Use `TOKEN_AMOUNT` only for buy-ins. Keep rounds/wait as generic integers. Resolve the `all` sentinel at the account/stack boundary. For poker raise presets, emit short action keys and look up the current preset amount in the callback handler; parse typed raises through `parse_token_amount`.

- [ ] **Step 4: Run affected tournament suites**

Run: `BOT_CHAT_THREAD_ID=0 ./.venv/Scripts/python.exe -m pytest test/commands/test_credit_commands.py test/commands/test_tournament_commands.py test/models/tournaments/test_roulette_tournament.py test/models/tournaments/test_poker_tournament.py -q`  
Expected: all existing gameplay behavior passes with arbitrary-size token stakes and unchanged round/wait limits.

### Task 5: Add Alembic startup migrations and SQLite text persistence

**Files:**
- Modify: `requirements.txt`
- Modify: `src/models/db/schema.sql:133-157`
- Modify: `src/models/db/db.py:40-64,152-234`
- Modify: `src/models/core/credits.py:13-21`
- Create: `alembic.ini`
- Create: `migrations/env.py`
- Create: `migrations/script.py.mako`
- Create: `migrations/versions/0001_existing_schema.py`
- Create: `migrations/versions/0002_token_amounts_text.py`
- Create: `src/models/db/migration_runner.py`
- Modify: `src/scripts/migrate_token_amounts.py`
- Create: `test/models/test_token_amount_migration.py`
- Delete: `src/models/db/migrations.py`

**Interfaces:**
- Alembic revision `0001` is the baseline for the pre-change schema; revision `0002` changes both monetary columns to SQLite `TEXT`.
- `migrate_database_on_startup(db_path: Path | None = None) -> Path | None` acquires a shared `FileLock`, returns immediately if Alembic is at head, otherwise backs up an existing DB and runs `alembic.command.upgrade(config, "head")`. It returns the backup path when an existing DB was backed up, or `None` when no backup was needed/current.
- `DB.__init__` invokes `migrate_database_on_startup(DB_PATH)` before opening the application connection or creating tables, then verifies both amount columns are `TEXT`.
- `DB` serializes `credits.credits` and `credit_history.credit_change` with `token_amount_to_storage` before pandas/SQLite binding and deserializes them as Python-int objects after reading.

- [ ] **Step 1: Write failing Alembic, startup, and persistence tests**

Rewrite `test/models/test_token_amount_migration.py` to use Alembic’s `Config`/`command` behavior through `migrate_database_on_startup`. Create a legacy SQLite DB with `INTEGER` amount columns, indexes, rows near the signed 64-bit limit, and no `alembic_version` row. Assert startup creates a backup, Alembic records version `0002`, both columns become `TEXT`, and every row/index/value is preserved. Assert a second and two concurrent startup calls create no second backup. Assert a fresh DB with no amount tables upgrades to head and is then initialized with `TEXT` tables by `DB`. Assert a failed upgrade keeps the backup and leaves the old data readable. Round-trip a balance and signed history delta larger than `2**63 - 1` through `DB.save_dataframe`/`load_table`, and assert `DB` automatically upgrades a legacy schema instead of requiring a manual step.

- [ ] **Step 2: Run the tests and verify they fail for missing Alembic setup**

Add the Alembic imports to the tests only after adding the dependency to `requirements.txt` and installing it in `.venv`. Run: `BOT_CHAT_THREAD_ID=0 ./.venv/Scripts/python.exe -m pytest test/models/test_token_amount_migration.py -q`  
Expected: the migration runner/config/revisions are missing, the old-schema startup does not reach revision `0002`, and a Python integer above SQLite’s limit still fails to save.

- [ ] **Step 3: Add the Alembic baseline and token revision**

Create `0001_existing_schema.py` with `revision = "0001"`, `down_revision = None`, and a no-op `upgrade()` because pre-change production databases already have this schema. Create `0002_token_amounts_text.py` with `revision = "0002"`, `down_revision = "0001"`; inspect both amount column affinities, no-op if both are already `TEXT`, batch-alter both `INTEGER` columns to `sa.Text()` on SQLite, and raise for a mixed/unknown schema. Preserve the credit-history primary key, unique constraint, and indexes. Make downgrade refuse to narrow arbitrary amounts back to `INTEGER`.

- [ ] **Step 4: Serialize amounts as text and wire startup orchestration**

Add `alembic` and `filelock` to `requirements.txt`. Configure Alembic to use `DB_PATH` (or a test-provided path) and set `target_metadata = None`. Implement `migrate_database_on_startup` with one lock file derived from the shared SQLite path; check the current Alembic revision while holding the lock; back up with `sqlite3.Connection.backup` only if an upgrade is pending; then run Alembic to head. Call it before `DB` opens its normal connection. Change the two schema declarations to `TEXT`, serialize both amount fields to decimal strings before `to_sql`, deserialize to Python-int object columns on reads, and pass `token_amount_from_storage` in `Credits.__init__`. Remove the custom `schema_migrations` table/module; Alembic’s `alembic_version` table is the sole migration tracker.

- [ ] **Step 5: Run Alembic and DB tests**

Run: `BOT_CHAT_THREAD_ID=0 ./.venv/Scripts/python.exe -m pytest test/models/test_token_amount_migration.py test/models/test_db.py test/models/test_models.py -q`  
Expected: legacy databases upgrade automatically from the `0001` baseline to `0002`, concurrent startup performs a single upgrade/backup, and values beyond signed 64-bit round-trip exactly.

- [ ] **Step 6: Run the full suite**

Run: `BOT_CHAT_THREAD_ID=0 ./.venv/Scripts/python.exe -m pytest`  
Expected: the full suite passes with normal DB construction auto-running the current Alembic revision before `CREATE TABLE` initialization.

- [ ] **Step 7: Run Alembic against an isolated new database**

Create a temporary DB path, run `migrate_database_on_startup(temp_path)`, then instantiate `DB` against that path and assert `credits.credits` and `credit_history.credit_change` are `TEXT`, `alembic_version` is `0002`, and no backup was created for a database file that did not exist before startup.

No migration command in this plan targets production; production behavior is exercised only with temporary legacy-schema files.

### Task 6: Make token calculations and history analytics exact

**Files:**
- Modify: `src/models/core/credits.py:44-50,96-128,130-181`
- Modify: `src/config/enums.py:193-216`
- Modify: `src/core/token_amount.py` (exact ratio scaling helpers)
- Modify: `src/models/tournaments/base_tournament.py:165-200`
- Modify: `src/models/tournaments/poker_tournament.py:143-151,282-306,471-501`
- Modify: `test/models/games/test_roulette.py`
- Create: `test/models/test_token_amount_math.py` (large credit, leaderboard, tournament, and probability tests)

**Interfaces:**
- Keep balances, wagers, history deltas, stacks, and payouts as Python `int` values in memory.
- Change amount-dependent percentage multipliers to exact integer/rational operations; do not convert raw amounts to `float`.
- Preserve current rounding/truncation and the current steal probability formula.
- Compute bet and steal leaderboard amounts/totals using Python integers, not NumPy fixed-width sums or string ordering.

- [ ] **Step 1: Write failing large-arithmetic tests**

Test gift/debit/credit updates with a value larger than 64-bit; exact roulette loss and green `35x` win; the 75% critical steal failure effect on an amount above `2**63`; steal probability for very large numerator/denominator; tournament payout multipliers, poker blind/pot sizing, and bot decisions when a call greatly exceeds the bot stack; and bet/steal leaderboard ranking and totals for amounts above `2**63`.

- [ ] **Step 2: Run focused tests and confirm failures**

Run: `BOT_CHAT_THREAD_ID=0 ./.venv/Scripts/python.exe -m pytest test/models/test_token_amount_math.py test/models/games/test_roulette.py -q`  
Expected: float scaling in steal effects, tournament payouts, blinds, pot presets, and a poker bot call-to-stack ratio overflows at huge values; fixed-width leaderboard operations misorder or overflow; already-safe Python-int balance updates and bounded steal ratios pass.

- [ ] **Step 3: Replace amount-dependent float math**

Use exact integer ratios for percentage effects and tournament payouts. Keep probability bounded to `[0, 1]` and take a square root only after forming the ratio, never after converting a raw large amount. Cap the poker bot's stack ratio at 3: higher values already saturate its call threshold and cannot satisfy the `<0.6` raise check. Preserve the existing `floor`/`round` outcomes.

- [ ] **Step 4: Replace amount leaderboard aggregation**

Convert history changes to Python integers, sort bet entries by exact `abs(credit_change)`, and aggregate steals in a Python `dict[int, int]` before sorting.

- [ ] **Step 5: Run all money-model tests**

Run: `BOT_CHAT_THREAD_ID=0 ./.venv/Scripts/python.exe -m pytest test/models/test_token_amount_math.py test/models/games/test_roulette.py test/models/tournaments/test_roulette_tournament.py test/models/tournaments/test_poker_tournament.py test/commands/test_credit_commands.py -q`  
Expected: all existing and new token arithmetic tests pass without float overflow or 64-bit aggregation.

### Task 7: Apply the approved token display format

**Files:**
- Modify: `src/models/core/credits.py`
- Modify: `src/models/games/roulette.py`
- Modify: `src/models/tournaments/base_tournament.py`
- Modify: `src/models/tournaments/roulette_tournament.py`
- Modify: `src/models/tournaments/poker_tournament.py`
- Modify: `src/models/tournaments/poker_table_renderer.py`
- Modify: `src/commands/credit_commands.py`
- Modify: `src/commands/tournament_commands.py`
- Modify: `src/commands/quiz_commands.py`
- Modify: `src/models/quizzes/base_guess_quiz.py`, `base_top_list_quiz.py`, `capital_quiz.py`, `city_quiz.py`, `flag_quiz.py`, `map_quiz.py`, `top_countries_quiz.py`, `tip_message.py`, `wordle_presenter.py`
- Modify: `src/models/events/holidays.py`
- Modify: `test/commands/test_credit_commands.py`
- Create: `test/models/test_token_amount_display.py`
- Create: `test/models/test_token_amount_quiz_display.py`
- Modify: `test/models/games/test_roulette.py`

**Interfaces:**
- All user-facing token balances, gifts, steals, wagers, stacks, pots, payouts, leaderboard amounts, and quiz/event rewards use `format_token_amount`.
- Exact amounts stay in model state and the database; formatting is presentation-only. Non-token numbers such as percentages, rounds, and quiz strikes remain unchanged.

- [ ] **Step 1: Write failing output-format tests**

Test the formatter’s threshold, exact mantissa, signs, and three-significant-digit overflow rounding; then assert formatted values at credit balance/gift/steal/leaderboard, roulette, tournament, poker caption/button/renderer, direct command, quiz-reward, tip, Wordle, and holiday message boundaries. Include a 5,000-digit poker stack/pot to prove presentation never invokes Python’s guarded integer-to-string conversion.

- [ ] **Step 2: Run focused display tests and confirm failure**

Run: `BOT_CHAT_THREAD_ID=0 ./.venv/Scripts/python.exe -m pytest test/models/test_token_amount_display.py test/models/test_token_amount_quiz_display.py test/commands/test_credit_commands.py -k 'display or formats_large or renderer' -q`  
Expected: raw decimal interpolation misses scientific display, and the 5,000-digit poker renderer fails at Python’s integer-string guard.

- [ ] **Step 3: Apply `format_token_amount` at every token output boundary**

Format values only when building user-facing strings in the listed files. Preserve calculation, callback, and storage values exactly; use the formatter for fixed rewards too, without changing their reward rules. Keep non-token numeric displays untouched and ensure rendered messages/captions fit their Telegram limits.

- [ ] **Step 4: Run output regression tests**

Run: `BOT_CHAT_THREAD_ID=0 ./.venv/Scripts/python.exe -m pytest test/core/test_token_amount.py test/models/test_token_amount_display.py test/models/test_token_amount_quiz_display.py test/models/test_token_amount_math.py test/models/games/test_roulette.py test/models/tournaments/test_poker_table_renderer.py test/models/tournaments/test_poker_tournament.py test/models/tournaments/test_roulette_tournament.py test/models/quizzes/test_base_top_list_quiz.py test/models/quizzes/test_capital_quiz.py test/models/quizzes/test_city_quiz.py test/models/quizzes/test_flag_quiz.py test/models/quizzes/test_map_quiz.py test/models/quizzes/test_top_countries_quiz.py test/models/quizzes/test_tip_message.py test/models/quizzes/test_wordle_presenter.py test/commands/test_credit_commands.py test/commands/test_cmd_guess_top_cities.py test/commands/test_cmd_guess_top_countries.py test/commands/test_cmd_guess_city.py test/commands/test_cmd_guess_flag.py -q`  
Expected: token output follows the threshold and precision contract; game/model balances remain exact integers.
### Task 8: Document operation and verify the full suite

**Files:**
- Modify: `data/misc/commands.txt:4-55`
- Modify: `README.md:21-45`
- Modify: `.github/workflows/python-app.yml:43-47`

- [ ] **Step 1: Document token syntax and migration operation**

Update command help for `/bet`, `/gift`, `/steal`, `/poker`, and `/tournament` to describe scientific amount notation and applicable `all` behavior. Add a README note that startup automatically applies pending Alembic revisions under a shared lock, revision `0001` represents the previous schema, revision `0002` converts the token columns to `TEXT`, and a timestamped SQLite backup is created before a pending migration. State that incompatible schemas stop startup, `/steal ... all` is unsupported, and `rounds`/`wait` limits are unchanged.

- [ ] **Step 2: Make CI use the test-only missing setting**

Change the pytest workflow line to `BOT_CHAT_THREAD_ID=0 pytest` (retain its current `PYTHONPATH` setup). Do not add any Telegram credentials or production values to CI.

- [ ] **Step 3: Run full tests and static checks**

Run:

```bash
BOT_CHAT_THREAD_ID=0 ./.venv/Scripts/python.exe -m pytest
./.venv/Scripts/python.exe -m compileall -q src test migrations
```

Expected: the complete pytest suite passes; `compileall` exits zero. Report any existing warnings without claiming they are fixed.

- [ ] **Step 4: Confirm no production migration or live bot run occurred**

Check `git status --short --untracked-files=normal`; confirm only the planned spec, plan, and feature files are present. Do not run `python -m src.scripts.migrate_token_amounts` against the production database, do not launch `src/main.py`, and do not commit without a separate user request.
