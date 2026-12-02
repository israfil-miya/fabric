import asyncio
import os

import discord
from discord import app_commands
from discord.ext import commands
from dotenv import load_dotenv

from dq_runner import run_dq_checks

load_dotenv()

DISCORD_BOT_TOKEN = os.getenv("DISCORD_BOT_TOKEN", "").strip()
ALLOWED_CHANNELS = {
    int(cid.strip())
    for cid in os.getenv("DISCORD_ALLOWED_CHANNEL_IDS", "").split(",")
    if cid.strip().isdigit()
}

intents = discord.Intents.default()
intents.message_content = True

bot = commands.Bot(command_prefix="!", intents=intents, help_command=None)


def _is_channel_allowed(channel_id: int) -> bool:
    return not ALLOWED_CHANNELS or channel_id in ALLOWED_CHANNELS


def build_discord_embed(result: dict) -> discord.Embed:
    ok = result["overall_success"]
    color = discord.Color.green() if ok else discord.Color.red()
    status_label = "ALL CHECKS PASSED" if ok else "QUALITY CHECK FAILURES DETECTED"
    title = f"Great Expectations Data Quality Report — {status_label}"

    embed = discord.Embed(
        title=title,
        description=(
            f"**Target:** `{result['target']}` | **Mode:** `{result['mode']}`\n"
            f"**Checks:** `{result['passed_checks']}/{result['total_checks']}` passed "
            f"(`{result['failed_checks']}` failed)"
        ),
        color=color,
    )

    for rep in result["reports"]:
        if rep.skipped_reason:
            embed.add_field(
                name=f"⏭ {rep.name}",
                value=f"Skipped: {rep.skipped_reason}",
                inline=False,
            )
            continue

        icon = "✅" if rep.success else "❌"
        lines = [f"Rows: `{rep.row_count:,}` | Passed: `{rep.passed_checks}/{rep.total_checks}`"]
        for chk in rep.checks:
            if not chk.success:
                col_txt = f"`{chk.column}` " if chk.column else ""
                lines.append(f"• **FAIL** `{chk.expectation_type}` {col_txt}→ `{chk.summary}`")
                if chk.sample_failures:
                    lines.append(f"  Sample failing keys/dates: `{', '.join(chk.sample_failures)}`")
            elif chk.expectation_type in (
                "expect_column_mean_to_be_between",
                "expect_column_median_to_be_between",
            ):
                lines.append(f"• {chk.expectation_type} (`{chk.column}`): `{chk.summary}`")

        embed.add_field(
            name=f"{icon} {rep.name}",
            value="\n".join(lines)[:1024],
            inline=False,
        )

    embed.set_footer(text=f"Great Expectations Runner • {result['generated_at_utc']}")
    return embed


class DQActionView(discord.ui.View):
    def __init__(self):
        super().__init__(timeout=None)

    async def _trigger(self, interaction: discord.Interaction, target: str, mode: str):
        if not _is_channel_allowed(interaction.channel_id):
            await interaction.response.send_message("Channel not authorized.", ephemeral=True)
            return
        await interaction.response.defer(thinking=True)
        try:
            result = await asyncio.to_thread(run_dq_checks, target, mode)
            await interaction.followup.send(embed=build_discord_embed(result), view=DQActionView())
        except Exception as exc:
            await interaction.followup.send(f"DQ run failed: `{exc}`")

    @discord.ui.button(label="Run Strict (98% SLA)", style=discord.ButtonStyle.danger, custom_id="dq_strict_btn")
    async def strict_btn(self, interaction: discord.Interaction, _button: discord.ui.Button):
        await self._trigger(interaction, "all", "strict")

    @discord.ui.button(label="Run Baseline (95% SLA)", style=discord.ButtonStyle.success, custom_id="dq_base_btn")
    async def base_btn(self, interaction: discord.Interaction, _button: discord.ui.Button):
        await self._trigger(interaction, "all", "baseline")

    @discord.ui.button(label="Check Live Weather", style=discord.ButtonStyle.primary, custom_id="dq_weather_btn")
    async def weather_btn(self, interaction: discord.Interaction, _button: discord.ui.Button):
        await self._trigger(interaction, "weather", "strict")


@bot.event
async def on_ready():
    bot.add_view(DQActionView())
    try:
        synced = await bot.tree.sync()
        print(f"Logged in as {bot.user} | Synced {len(synced)} slash commands")
    except Exception as exc:
        print(f"Logged in as {bot.user} | Slash sync warning: {exc}")


@bot.command(name="dq")
async def dq_prefix(ctx: commands.Context, arg1: str = "all", arg2: str = "strict"):
    if not _is_channel_allowed(ctx.channel.id):
        return

    # Support both `!dq strict` / `!dq baseline` and `!dq taxi` / `!dq air_quality strict`
    if arg1.lower() in ("strict", "baseline"):
        target, mode = "all", arg1.lower()
    else:
        target, mode = arg1.lower(), arg2.lower()

    async with ctx.typing():
        try:
            result = await asyncio.to_thread(run_dq_checks, target, mode)
            await ctx.reply(embed=build_discord_embed(result), view=DQActionView())
        except Exception as exc:
            await ctx.reply(f"Error running Great Expectations: `{exc}`")


@bot.command(name="dq_help")
async def dq_help(ctx: commands.Context):
    if not _is_channel_allowed(ctx.channel.id):
        return
    await ctx.reply(
        "**Great Expectations Data Quality Bot Commands**\n"
        "• `!dq` or `!dq strict` — Run all suites with 98% PM2.5 coverage SLA (demonstrates real 21-day failure)\n"
        "• `!dq baseline` — Run all suites with 95% PM2.5 coverage threshold (passes all checks)\n"
        "• `!dq <target>` — Run a single suite (`taxi`, `air_quality`, `fx`, `audit`, `weather`)\n"
        "• `/dq` — Slash command version with dropdown options"
    )


@bot.tree.command(name="dq", description="Run Great Expectations data quality checks and post a report")
@app_commands.describe(
    target="Dataset scope: all, taxi, air_quality, fx, audit, or weather",
    mode="strict (98% PM2.5 SLA, exposes low-coverage dates) or baseline (95%)",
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
async def dq_slash(interaction: discord.Interaction, target: str = "all", mode: str = "strict"):
    if not _is_channel_allowed(interaction.channel_id):
        await interaction.response.send_message("Channel not authorized.", ephemeral=True)
        return
    await interaction.response.defer(thinking=True)
    try:
        result = await asyncio.to_thread(run_dq_checks, target, mode)
        await interaction.followup.send(embed=build_discord_embed(result), view=DQActionView())
    except Exception as exc:
        await interaction.followup.send(f"DQ run failed: `{exc}`")


if __name__ == "__main__":
    if not DISCORD_BOT_TOKEN:
        raise RuntimeError("DISCORD_BOT_TOKEN environment variable is required.")
    bot.run(DISCORD_BOT_TOKEN)
