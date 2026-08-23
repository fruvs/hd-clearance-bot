"""A button click must run its handler exactly once.

Every ``checkstock:`` click was running the whole eight-store pipeline twice,
because three separate places all claimed the same custom_id: the View's own
button callback, the ``@bot.listen("on_interaction")`` router, and the
``@bot.event`` ``on_interaction`` override. discord.py dispatches an event to
the override *and* to every listener, and the view store dispatches to the view
independently of both -- so they stack rather than compete.

The user-visible damage was not just the duplicate work. The scan scheduler
serialises the copies, so the second one finished 30-60s later and its DM
landed after the user had already clicked a *different* item's button, which
reads as "every button returns the first item I clicked".
"""

import ast
import pathlib

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
BOT_SRC = (REPO_ROOT / "bot.py").read_text(encoding="utf-8")
BOT_TREE = ast.parse(BOT_SRC)


def _calls_to(func_name):
    """Line numbers of every call to func_name anywhere in bot.py."""
    return [
        node.lineno
        for node in ast.walk(BOT_TREE)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id == func_name
    ]


def test_checkstock_pipeline_has_exactly_one_caller():
    """Exactly one place may kick off the check-stock pipeline.

    Two callers means two DMs, two find_stores runs and sixteen store scans
    per click.
    """
    callers = _calls_to("_perform_checkstock_and_dm")
    assert len(callers) == 1, (
        "_perform_checkstock_and_dm is invoked from %d places (lines %s); "
        "a click fires all of them" % (len(callers), callers)
    )


def test_monitor_click_has_exactly_one_caller():
    callers = _calls_to("_handle_monitor_click")
    assert len(callers) == 1, (
        "_handle_monitor_click is invoked from %d places (lines %s); "
        "a click fires all of them" % (len(callers), callers)
    )


def test_bot_calls_no_discord_api_that_does_not_exist():
    """Catch handlers wired to events discord.py never dispatches.

    ``on_application_command`` was registered with ``@bot.event`` and so looked
    live, but the library dispatches no such event -- the body never ran, which
    is why maintenance mode silently did nothing, and its last line called
    ``bot._process_application_commands``, a method commands.Bot does not have.
    """
    import discord
    from discord.ext import commands

    for attr in ("_process_application_commands",):
        assert not hasattr(commands.Bot, attr), (
            "discord.py grew %s; this guard can be relaxed" % attr
        )
        used = [
            n.lineno
            for n in ast.walk(BOT_TREE)
            if isinstance(n, ast.Attribute) and n.attr == attr
        ]
        assert not used, (
            "bot.py calls bot.%s at line(s) %s, which commands.Bot %s "
            "does not define" % (attr, used, discord.__version__)
        )

    # Every @bot.event handler must name an event the library actually emits.
    dispatched = {
        n[3:]
        for n in dir(discord.Client) + dir(commands.Bot)
        if n.startswith("on_")
    } | {"app_command_completion", "interaction", "ready", "message"}
    for node in BOT_TREE.body:
        if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        is_event = any(
            isinstance(d, ast.Attribute)
            and d.attr == "event"
            and isinstance(d.value, ast.Name)
            and d.value.id == "bot"
            for d in node.decorator_list
        )
        if is_event and node.name.startswith("on_"):
            assert node.name[3:] in dispatched, (
                "@bot.event %s is never dispatched by discord.py %s, so its "
                "body is dead code" % (node.name, discord.__version__)
            )


def test_button_callbacks_take_the_interaction_first():
    """
    discord.py binds an item callback as ``(view, interaction, item)``.

    ``ConfirmView`` declared ``(self, button, interaction)``, so ``interaction``
    held the Button and ``interaction.response.defer()`` raised AttributeError.
    Every ``/clearwatch`` and ``/removewatch`` confirmation click showed
    Discord's red "This interaction failed" and logged a traceback -- and
    nothing failed at import, so the file carried it alongside three other
    views that had the order right.
    """
    offenders = []
    for node in ast.walk(BOT_TREE):
        if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        decorated = any(
            isinstance(d, ast.Call)
            and isinstance(d.func, ast.Attribute)
            and d.func.attr in ("button", "select")
            for d in node.decorator_list
        )
        if not decorated:
            continue
        args = [a.arg for a in node.args.args]
        # (self, interaction, item) -- the second parameter is the interaction.
        if len(args) < 2 or args[1] != "interaction":
            offenders.append(f"{node.name} at line {node.lineno} takes {args}")

    assert not offenders, (
        "discord.py passes the Interaction second; these take something else, "
        "so the click raises AttributeError at runtime: " + "; ".join(offenders)
    )
