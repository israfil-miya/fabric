import asyncio
import io
import os
from datetime import date, timedelta
from typing import Any

import discord
from discord import app_commands
from discord.ext import commands
from dotenv import load_dotenv

from dq_runner import (
    MODE_PM25_MOSTLY,
    CheckResult,
    SuiteReport,
    humanize_expectation_type,
    run_dq_checks,
)

load_dotenv()

DISCORD_BOT_TOKEN = os.getenv("DISCORD_BOT_TOKEN", "").strip()
ALLOWED_CHANNELS = {
    int(cid.strip())
    for cid in os.getenv("DISCORD_ALLOWED_CHANNEL_IDS", "").split(",")
    if cid.strip().isdigit()
}

EMBED_TITLE_LIMIT = 256
EMBED_DESCRIPTION_LIMIT = 4096
EMBED_FIELD_NAME_LIMIT = 256
EMBED_FIELD_VALUE_LIMIT = 1024
EMBED_FOOTER_LIMIT = 2048
EMBED_TOTAL_LIMIT = 6000
EMBED_MAX_FIELDS = 25

METRIC_EXPECTATION_TYPES = (
    "expect_column_mean_to_be_between",
    "expect_column_median_to_be_between",
    "expect_column_stdev_to_be_between",
)

intents = discord.Intents.default()
intents.message_content = True

bot = commands.Bot(command_prefix="!", intents=intents, help_command=None)


def _is_channel_allowed(channel_id: int) -> bool:
    return not ALLOWED_CHANNELS or channel_id in ALLOWED_CHANNELS


def _tolerance_pct_str(mostly: float) -> str:
    pct = round((1.0 - mostly) * 100.0, 2)
    return f"{int(pct)}%" if abs(pct - round(pct)) < 1e-9 else f"{pct:g}%"


def truncate_at_line(text: str, limit: int, marker: str = "\n...") -> str:
    """Truncate text to at most `limit` characters at a line (or word) boundary."""
    if len(text) <= limit:
        return text
    if limit <= len(marker):
        return text[:limit]
    budget = limit - len(marker)
    head = text[:budget]
    nl = head.rfind("\n")
    if nl > 0:
        return head[:nl] + marker
    sp = head.rfind(" ")
    if sp > 0:
        return head[:sp] + marker
    return head + marker


def _range_width(chk: CheckResult) -> float | None:
    if chk.min_value is not None and chk.max_value is not None:
        return float(chk.max_value) - float(chk.min_value)
    return None


def _format_number(value: float | int, range_width: float | None = None) -> str:
    """Format numeric metrics with max 2 decimals unless narrow unit range requires more."""
    if isinstance(value, int):
        return f"{value:,}"
    if range_width is not None and 0 < range_width < 2.0:
        formatted = f"{value:,.4f}"
        whole, frac = formatted.split(".")
        frac_trimmed = frac.rstrip("0")
        if len(frac_trimmed) < 2:
            frac_trimmed = frac[:2]
        return f"{whole}.{frac_trimmed}"
    rounded = round(float(value), 2)
    if abs(rounded - round(rounded)) < 1e-9:
        return f"{int(round(rounded)):,}"
    formatted = f"{rounded:,.2f}"
    return formatted.rstrip("0").rstrip(".")


def _format_allowed_range(chk: CheckResult) -> str:
    width = _range_width(chk)
    if chk.min_value is not None and chk.max_value is not None:
        return f"{_format_number(chk.min_value, width)} to {_format_number(chk.max_value, width)}"
    if chk.min_value is not None:
        return f">= {_format_number(chk.min_value, width)}"
    if chk.max_value is not None:
        return f"<= {_format_number(chk.max_value, width)}"
    return "unspecified range"


def _is_near_boundary(chk: CheckResult) -> bool:
    if chk.expectation_type not in METRIC_EXPECTATION_TYPES:
        return False
    if chk.observed_value is None or chk.min_value is None or chk.max_value is None:
        return False
    width = float(chk.max_value) - float(chk.min_value)
    if width <= 0:
        return False
    margin = 0.10 * width
    obs = float(chk.observed_value)
    return obs <= float(chk.min_value) + margin or obs >= float(chk.max_value) - margin


def _format_metric_line(chk: CheckResult, include_debug_type: bool = False) -> str:
    label = humanize_expectation_type(chk.expectation_type)
    col = chk.column or "table"
    width = _range_width(chk)
    obs_str = (
        _format_number(chk.observed_value, width)
        if chk.observed_value is not None
        else chk.summary
    )
    line = f"{col} {label} {obs_str} (allowed {_format_allowed_range(chk)})"
    if include_debug_type:
        line += f" [{chk.expectation_type}]"
    return line


def collapse_date_ranges(samples: list[str], max_chars: int | None = None) -> tuple[str, bool]:
    """Collapse sorted ISO dates into contiguous ranges, truncating only at range boundaries."""
    if not samples:
        return "", False

    parsed: list[date] = []
    for item in samples:
        try:
            parsed.append(date.fromisoformat(item.strip()))
        except ValueError:
            parsed = []
            break

    if parsed:
        unique_dates = sorted(set(parsed))
        tokens: list[tuple[str, int]] = []
        run_start = unique_dates[0]
        run_end = unique_dates[0]
        for cur in unique_dates[1:]:
            if cur == run_end + timedelta(days=1):
                run_end = cur
            else:
                lbl = run_start.isoformat() if run_start == run_end else f"{run_start.isoformat()} to {run_end.isoformat()}"
                tokens.append((lbl, (run_end - run_start).days + 1))
                run_start = cur
                run_end = cur
        lbl = run_start.isoformat() if run_start == run_end else f"{run_start.isoformat()} to {run_end.isoformat()}"
        tokens.append((lbl, (run_end - run_start).days + 1))

        total_count = len(unique_dates)
        unit = "day" if total_count == 1 else "days"
        full_text = ", ".join(tok for tok, _ in tokens) + f" ({total_count} {unit})"
        if max_chars is None or len(full_text) <= max_chars:
            return full_text, False

        kept: list[str] = []
        kept_days = 0
        for tok, days_in_tok in tokens:
            remaining = total_count - (kept_days + days_in_tok)
            candidate_body = ", ".join([*kept, tok])
            suffix = f" ({remaining} more)" if remaining > 0 else f" ({total_count} {unit})"
            if len(candidate_body) + len(suffix) <= max_chars:
                kept.append(tok)
                kept_days += days_in_tok
            else:
                break

        if not kept and tokens:
            first_tok, first_days = tokens[0]
            remaining = total_count - first_days
            suffix = f" ({remaining} more)" if remaining > 0 else ""
            if len(first_tok) + len(suffix) <= max_chars:
                return first_tok + suffix, remaining > 0
            return f"({total_count} {unit}; see attached report)", True

        remaining = total_count - kept_days
        return ", ".join(kept) + f" ({remaining} more)", remaining > 0

    # Non-date samples: truncate only at whole-token boundaries
    total_items = len(samples)
    full_text = ", ".join(samples)
    if max_chars is None or len(full_text) <= max_chars:
        return full_text, False

    kept_items: list[str] = []
    for item in samples:
        remaining = total_items - (len(kept_items) + 1)
        candidate_body = ", ".join([*kept_items, item])
        suffix = f" ({remaining} more)" if remaining > 0 else ""
        if len(candidate_body) + len(suffix) <= max_chars:
            kept_items.append(item)
        else:
            break
    if not kept_items:
        return f"({total_items} items; see attached report)", True
    remaining = total_items - len(kept_items)
    return ", ".join(kept_items) + f" ({remaining} more)", remaining > 0


def _format_failed_check(
    rep: SuiteReport,
    chk: CheckResult,
    result: dict[str, Any],
    verbose: bool = False,
) -> str:
    thresholds = result.get("mode_thresholds") or MODE_PM25_MOSTLY
    is_pm25_null = (
        rep.name == "fact_air_quality_daily_citywide"
        and chk.expectation_type == "expect_column_values_to_not_be_null"
        and chk.column == "network_mean_pm25"
    )
    if is_pm25_null and chk.unexpected_count is not None:
        total_n = chk.element_count or rep.row_count
        u_cnt = chk.unexpected_count
        u_pct = (
            chk.unexpected_percent
            if chk.unexpected_percent is not None
            else (u_cnt / total_n * 100.0 if total_n else 0.0)
        )
        strict_tol = _tolerance_pct_str(thresholds["strict"])
        base_tol = _tolerance_pct_str(thresholds["baseline"])
        other_mode = "baseline" if result.get("mode") == "strict" else "strict"
        other_mostly = thresholds[other_mode]
        other_passes = total_n > 0 and (1.0 - (u_cnt / total_n)) >= other_mostly
        verdict = f"passes under {other_mode}" if other_passes else f"also fails under {other_mode}"
        line = (
            f"`{chk.column}` is null in {u_cnt:,} of {total_n:,} rows ({u_pct:.2f}%). "
            f"Strict allows {strict_tol}; baseline allows {base_tol}, so it {verdict}."
        )
        if verbose:
            line += f" [{chk.expectation_type}]"
        return line

    desc = chk.description or (
        f"{chk.column} {humanize_expectation_type(chk.expectation_type)}".strip()
        if chk.column
        else humanize_expectation_type(chk.expectation_type)
    )
    if chk.expectation_type in METRIC_EXPECTATION_TYPES and chk.observed_value is not None:
        line = f"{_format_metric_line(chk, include_debug_type=verbose)} failed"
        return line

    if chk.unexpected_count is not None:
        total_n = chk.element_count or rep.row_count
        u_cnt = chk.unexpected_count
        u_pct = (
            chk.unexpected_percent
            if chk.unexpected_percent is not None
            else (u_cnt / total_n * 100.0 if total_n else 0.0)
        )
        if chk.mostly is not None:
            tol = _tolerance_pct_str(chk.mostly)
            line = f"{desc} failed in {u_cnt:,} of {total_n:,} rows ({u_pct:.2f}%; allowed <= {tol})."
        elif chk.min_value is not None or chk.max_value is not None:
            line = f"{desc} ({_format_allowed_range(chk)}) failed in {u_cnt:,} of {total_n:,} rows ({u_pct:.2f}%)."
        elif chk.value_set is not None:
            allowed = ", ".join(str(v) for v in chk.value_set)
            line = f"{desc} ({allowed}) failed in {u_cnt:,} of {total_n:,} rows ({u_pct:.2f}%)."
        else:
            line = f"{desc} failed in {u_cnt:,} of {total_n:,} rows ({u_pct:.2f}%)."
    else:
        line = f"{desc}: {chk.summary}"

    if verbose:
        line += f" [{chk.expectation_type}]"
    return line


def _build_full_text_report(result: dict[str, Any]) -> str:
    """Build untruncated plain-text report for optional .txt attachment on overflow."""
    reports: list[SuiteReport] = result["reports"]
    thresholds = result.get("mode_thresholds") or MODE_PM25_MOSTLY
    has_citywide = any(r.name == "fact_air_quality_daily_citywide" for r in reports)
    lines = [
        f"Data quality report | {result['generated_at_utc']}",
        f"Target: {result['target']} | Passed: {result['passed_checks']}/{result['total_checks']}",
    ]
    if has_citywide:
        tol = _tolerance_pct_str(thresholds[result["mode"]])
        lines.append(f"Mode: {result['mode']} (PM2.5 null tolerance {tol})")
    lines.append("")

    ordered = sorted(reports, key=lambda r: (bool(r.skipped_reason), r.success))
    for rep in ordered:
        if rep.skipped_reason:
            lines.append(f"{rep.name}: skipped ({rep.skipped_reason})")
            continue
        state = "PASS" if rep.success else "FAIL"
        lines.append(f"{rep.name}: {state} ({rep.passed_checks}/{rep.total_checks} checks, {rep.row_count:,} rows)")
        for chk in rep.checks:
            if not chk.success:
                lines.append(f"  - FAIL: {_format_failed_check(result=result, rep=rep, chk=chk, verbose=True)}")
                if chk.sample_failures:
                    collapsed, _ = collapse_date_ranges(chk.sample_failures, max_chars=None)
                    lines.append(f"    Failing dates/values: {collapsed}")
            elif chk.expectation_type in METRIC_EXPECTATION_TYPES:
                lines.append(f"  - {_format_metric_line(chk, include_debug_type=True)}")
    return "\n".join(lines)


def _embed_char_count(embed: discord.Embed) -> int:
    total = len(embed.title or "") + len(embed.description or "")
    if embed.footer and embed.footer.text:
        total += len(embed.footer.text)
    if embed.author and embed.author.name:
        total += len(embed.author.name)
    for fld in embed.fields:
        total += len(fld.name or "") + len(fld.value or "")
    return total


def build_discord_report(result: dict[str, Any], verbose: bool = False) -> tuple[discord.Embed, str | None]:
    """Build a limit-safe Discord embed and optional full-text overflow attachment."""
    reports: list[SuiteReport] = result["reports"]
    thresholds = result.get("mode_thresholds") or MODE_PM25_MOSTLY
    active = [r for r in reports if not r.skipped_reason]
    skipped = [r for r in reports if r.skipped_reason]
    ok = bool(result["overall_success"])

    if result["total_checks"] == 0 and skipped:
        title = "Data quality: checks skipped"
        color = discord.Color.orange() if hasattr(discord.Color, "orange") else discord.Color.red()
    elif skipped and result["failed_checks"] == 0:
        title = f"Data quality: incomplete ({len(skipped)} inputs skipped)"
        color = discord.Color.orange() if hasattr(discord.Color, "orange") else discord.Color.red()
    elif ok:
        title = f"Data quality: all {result['total_checks']} checks passed"
        color = discord.Color.green()
    else:
        title = f"Data quality: {result['failed_checks']} of {result['total_checks']} checks failed"
        color = discord.Color.red()
    title = truncate_at_line(title, EMBED_TITLE_LIMIT, marker="...")

    table_word = "table" if len(active) == 1 else "tables"
    desc_parts = [f"Target: {result['target']} ({len(active)} {table_word})"]
    has_citywide = any(r.name == "fact_air_quality_daily_citywide" for r in reports)
    if has_citywide:
        tol = _tolerance_pct_str(thresholds[result["mode"]])
        desc_parts.append(f"Mode: {result['mode']} (PM2.5 null tolerance {tol})")
    if skipped:
        skip_summary = ", ".join(f"{r.name}: {r.skipped_reason}" for r in skipped)
        desc_parts.append(f"Skipped: {skip_summary}")
    description = truncate_at_line(" | ".join(desc_parts), EMBED_DESCRIPTION_LIMIT, marker="...")

    footer_text = truncate_at_line(str(result["generated_at_utc"]), EMBED_FOOTER_LIMIT, marker="...")

    embed = discord.Embed(title=title, description=description, color=color)
    embed.set_footer(text=footer_text)

    pending_fields: list[tuple[str, str]] = []
    truncated = False

    failing_reports = [r for r in active if not r.success]
    passing_reports = [r for r in active if r.success]

    if verbose:
        for rep in [*failing_reports, *passing_reports]:
            lines = [f"`{rep.name}`"]
            for chk in rep.checks:
                if not chk.success:
                    lines.append(_format_failed_check(rep, chk, result, verbose=False))
                    if chk.sample_failures:
                        remaining_budget = max(80, EMBED_FIELD_VALUE_LIMIT - len("\n".join(lines)) - 30)
                        collapsed, was_cut = collapse_date_ranges(chk.sample_failures, max_chars=remaining_budget)
                        truncated = truncated or was_cut
                        lines.append(f"Dates/values: {collapsed}")
                elif chk.expectation_type in METRIC_EXPECTATION_TYPES:
                    lines.append(_format_metric_line(chk, include_debug_type=False))
            val_text = "\n".join(lines)
            if len(val_text) > EMBED_FIELD_VALUE_LIMIT:
                truncated = True
                val_text = truncate_at_line(val_text, EMBED_FIELD_VALUE_LIMIT)
            field_title = f"{rep.row_count:,} rows · {rep.passed_checks}/{rep.total_checks} checks passed"
            pending_fields.append((field_title[:EMBED_FIELD_NAME_LIMIT], val_text))
    elif ok:
        near_lines: list[str] = []
        for rep in passing_reports:
            for chk in rep.checks:
                if chk.success and _is_near_boundary(chk):
                    near_lines.append(_format_metric_line(chk, include_debug_type=False))
        if near_lines:
            val_text = "\n".join(near_lines)
            if len(val_text) > EMBED_FIELD_VALUE_LIMIT:
                truncated = True
                val_text = truncate_at_line(val_text, EMBED_FIELD_VALUE_LIMIT)
            pending_fields.append(("Metrics near threshold", val_text))
    else:
        for rep in failing_reports:
            lines = [f"`{rep.name}` ({rep.row_count:,} rows)"]
            for chk in rep.checks:
                if not chk.success:
                    lines.append(_format_failed_check(rep, chk, result, verbose=False))
                    if chk.sample_failures:
                        prefix_len = len("\n".join(lines)) + 16
                        budget = max(80, EMBED_FIELD_VALUE_LIMIT - prefix_len)
                        collapsed, was_cut = collapse_date_ranges(chk.sample_failures, max_chars=budget)
                        truncated = truncated or was_cut
                        lines.append(f"Dates/values: {collapsed}")
            val_text = "\n".join(lines)
            if len(val_text) > EMBED_FIELD_VALUE_LIMIT:
                truncated = True
                val_text = truncate_at_line(val_text, EMBED_FIELD_VALUE_LIMIT)
            fail_word = "check" if rep.failed_checks == 1 else "checks"
            pending_fields.append((f"{rep.failed_checks} {fail_word} failed", val_text))

        if passing_reports:
            n_pass = len(passing_reports)
            word = "table" if n_pass == 1 else "tables"
            pending_fields.append(("Other tables", f"{n_pass} other {word} passed."))

    for rep in skipped:
        pending_fields.append(("Skipped table", f"`{rep.name}`: {rep.skipped_reason}"))

    # Enforce Discord's 25-field and 6000-char total embed limits without dropping silently.
    overflow_marker_name = "Truncated"
    overflow_marker_value = "Full details exceeded Discord limits; see attached .txt report."
    reserve_chars = len(overflow_marker_name) + len(overflow_marker_value)

    for idx, (fname, fval) in enumerate(pending_fields):
        safe_name = truncate_at_line(fname, EMBED_FIELD_NAME_LIMIT, marker="...")
        safe_val = truncate_at_line(fval, EMBED_FIELD_VALUE_LIMIT)
        if safe_val != fval:
            truncated = True

        has_more = idx < len(pending_fields) - 1
        max_fields_now = EMBED_MAX_FIELDS - (1 if has_more else 0)
        projected = _embed_char_count(embed) + len(safe_name) + len(safe_val)
        budget_limit = EMBED_TOTAL_LIMIT - (reserve_chars if has_more else 0)

        if len(embed.fields) >= max_fields_now or projected > budget_limit:
            remaining_budget = budget_limit - _embed_char_count(embed) - len(safe_name)
            if remaining_budget >= 120 and len(embed.fields) < max_fields_now:
                safe_val = truncate_at_line(safe_val, remaining_budget)
                embed.add_field(name=safe_name, value=safe_val, inline=False)
            truncated = True
            break

        embed.add_field(name=safe_name, value=safe_val, inline=False)

    if truncated and len(embed.fields) < EMBED_MAX_FIELDS:
        if _embed_char_count(embed) + reserve_chars <= EMBED_TOTAL_LIMIT:
            embed.add_field(name=overflow_marker_name, value=overflow_marker_value, inline=False)

    attachment_text = _build_full_text_report(result) if truncated else None
    return embed, attachment_text


def _has_citywide_suite(result: dict[str, Any]) -> bool:
    return any(r.name == "fact_air_quality_daily_citywide" for r in result.get("reports", []))


def build_report_view(result: dict[str, Any]) -> discord.ui.View | None:
    """Attach mode re-run buttons only when PM2.5 null-tolerance mode applies to the run."""
    return DQActionView() if _has_citywide_suite(result) else None


def build_discord_embed(result: dict[str, Any], verbose: bool = False) -> discord.Embed:
    """Return only the formatted Discord embed for a DQ result dict."""
    embed, _ = build_discord_report(result, verbose=verbose)
    return embed


async def _retire_clicked_view(interaction: discord.Interaction) -> None:
    if interaction.message is None:
        return
    try:
        await interaction.message.edit(view=None)
    except Exception:
        pass


async def _run_and_send_interaction(
    interaction: discord.Interaction,
    target: str,
    mode: str,
    verbose: bool = False,
    from_button: bool = False,
) -> None:
    if not _is_channel_allowed(interaction.channel_id):
        await interaction.response.send_message(
            "This channel is not authorized for data quality checks.",
            ephemeral=True,
        )
        return

    await interaction.response.defer(thinking=True)
    try:
        result = await asyncio.to_thread(run_dq_checks, target, mode)
        embed, attachment_text = build_discord_report(result, verbose=verbose)
        view = build_report_view(result)
        send_kwargs: dict[str, Any] = {"embed": embed}
        if view is not None:
            send_kwargs["view"] = view
        if attachment_text is not None:
            filename = f"dq_report_{result['target']}_{result['mode']}.txt"
            send_kwargs["file"] = discord.File(io.BytesIO(attachment_text.encode("utf-8")), filename=filename)
        await interaction.followup.send(**send_kwargs)
        if from_button:
            await _retire_clicked_view(interaction)
    except Exception as exc:
        await interaction.followup.send(f"Data quality run failed: {exc}")


def _extract_button_target(interaction: discord.Interaction) -> str:
    """Recover target ('all', 'air_quality', or 'aq') from the clicked embed description."""
    try:
        if interaction.message and interaction.message.embeds:
            desc = interaction.message.embeds[0].description or ""
            if desc.startswith("Target: "):
                candidate = desc.removeprefix("Target: ").split(" ", 1)[0].strip().lower()
                if candidate in ("all", "air_quality", "aq"):
                    return candidate
    except Exception:
        pass
    return "all"


class DQActionView(discord.ui.View):
    def __init__(self):
        super().__init__(timeout=None)
        strict_tol = _tolerance_pct_str(MODE_PM25_MOSTLY["strict"])
        base_tol = _tolerance_pct_str(MODE_PM25_MOSTLY["baseline"])
        self.strict_btn.label = f"Re-run strict (PM2.5 nulls <= {strict_tol})"
        self.base_btn.label = f"Re-run baseline (PM2.5 nulls <= {base_tol})"

    @discord.ui.button(
        label="Re-run strict",
        style=discord.ButtonStyle.secondary,
        custom_id="dq_strict_btn",
    )
    async def strict_btn(self, interaction: discord.Interaction, _button: discord.ui.Button):
        target = _extract_button_target(interaction)
        await _run_and_send_interaction(interaction, target, "strict", from_button=True)

    @discord.ui.button(
        label="Re-run baseline",
        style=discord.ButtonStyle.secondary,
        custom_id="dq_base_btn",
    )
    async def base_btn(self, interaction: discord.Interaction, _button: discord.ui.Button):
        target = _extract_button_target(interaction)
        await _run_and_send_interaction(interaction, target, "baseline", from_button=True)


@bot.event
async def on_ready():
    bot.add_view(DQActionView())
    try:
        synced = await bot.tree.sync()
        print(f"Logged in as {bot.user} | Synced {len(synced)} slash commands")
    except Exception as exc:
        print(f"Logged in as {bot.user} | Slash sync warning: {exc}")


def _parse_prefix_args(args: tuple[str, ...]) -> tuple[str, str, bool]:
    target = "all"
    mode = "strict"
    verbose = False
    positional: list[str] = []

    for raw in args:
        tok = raw.strip().lower()
        if tok in ("verbose", "-v", "--verbose"):
            verbose = True
        elif tok in ("strict", "baseline"):
            mode = tok
        else:
            positional.append(tok)

    if positional:
        target = positional[0]
    return target, mode, verbose


@bot.command(name="dq")
async def dq_prefix(ctx: commands.Context, *args: str):
    if not _is_channel_allowed(ctx.channel.id):
        return

    target, mode, verbose = _parse_prefix_args(args)
    async with ctx.typing():
        try:
            result = await asyncio.to_thread(run_dq_checks, target, mode)
            embed, attachment_text = build_discord_report(result, verbose=verbose)
            view = build_report_view(result)
            reply_kwargs: dict[str, Any] = {"embed": embed}
            if view is not None:
                reply_kwargs["view"] = view
            if attachment_text is not None:
                filename = f"dq_report_{result['target']}_{result['mode']}.txt"
                reply_kwargs["file"] = discord.File(io.BytesIO(attachment_text.encode("utf-8")), filename=filename)
            await ctx.reply(**reply_kwargs)
        except Exception as exc:
            await ctx.reply(f"Data quality run failed: {exc}")


@bot.command(name="dq_help")
async def dq_help(ctx: commands.Context):
    if not _is_channel_allowed(ctx.channel.id):
        return
    strict_tol = _tolerance_pct_str(MODE_PM25_MOSTLY["strict"])
    base_tol = _tolerance_pct_str(MODE_PM25_MOSTLY["baseline"])
    await ctx.reply(
        "Data quality bot commands:\n"
        f"!dq or !dq strict — run all suites with strict PM2.5 null tolerance (<= {strict_tol}).\n"
        f"!dq baseline — run all suites with baseline PM2.5 null tolerance (<= {base_tol}).\n"
        "!dq <target> [strict|baseline] [verbose] — run one suite (taxi, air_quality, fx, audit, weather) and optionally include per-table metrics.\n"
        "/dq — slash command with target, mode, and verbose options."
    )


@bot.tree.command(name="dq", description="Run data quality checks and post a summary report")
@app_commands.describe(
    target="Dataset scope: all, taxi, air_quality, fx, audit, or weather",
    mode=(
        f"PM2.5 null tolerance mode: strict ({_tolerance_pct_str(MODE_PM25_MOSTLY['strict'])}) "
        f"or baseline ({_tolerance_pct_str(MODE_PM25_MOSTLY['baseline'])})"
    ),
    verbose="Include per-table row counts and all metrics with allowed ranges",
)
@app_commands.choices(
    target=[
        app_commands.Choice(name="all", value="all"),
        app_commands.Choice(name="taxi", value="taxi"),
        app_commands.Choice(name="air_quality", value="air_quality"),
        app_commands.Choice(name="fx", value="fx"),
        app_commands.Choice(name="audit", value="audit"),
        app_commands.Choice(name="weather", value="weather"),
    ],
    mode=[
        app_commands.Choice(name="strict", value="strict"),
        app_commands.Choice(name="baseline", value="baseline"),
    ],
)
async def dq_slash(
    interaction: discord.Interaction,
    target: str = "all",
    mode: str = "strict",
    verbose: bool = False,
):
    await _run_and_send_interaction(interaction, target, mode, verbose=verbose, from_button=False)


if __name__ == "__main__":
    if not DISCORD_BOT_TOKEN:
        raise RuntimeError("DISCORD_BOT_TOKEN environment variable is required.")
    bot.run(DISCORD_BOT_TOKEN)
