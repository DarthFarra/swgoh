import swgoh.bot.services.raid_report as raid_report
from swgoh.bot.services.raid_report import (
    RaidHistoryRow,
    parse_raid_threshold,
    read_raid_history_rows,
    render_raid_report,
    raid_name,
)


def test_raid_report_header_and_sections():
    rows = [
        RaidHistoryRow("2026-11-15", "1", "Alpha", "droiddestruction", 11_000_000, 10, "", "Guild"),
        RaidHistoryRow("2026-11-15", "2", "Beta", "droiddestruction", 9_000_000, 10, "", "Guild"),
        RaidHistoryRow("2026-11-15", "3", "Gamma", "droiddestruction", 8_000_000, 7, "", "Guild"),
        RaidHistoryRow("2026-11-09", "1", "Alpha", "droiddestruction", 10_000_000, 8, "", "Guild"),
        RaidHistoryRow("2026-11-09", "2", "Beta", "droiddestruction", 7_000_000, 8, "", "Guild"),
        RaidHistoryRow("2026-11-09", "3", "Gamma", "droiddestruction", 8_000_000, 9, "", "Guild"),
    ]
    report = render_raid_report(
        "Guild",
        rows,
        {"alpha": "alpha_tg", "beta": None, "gamma": None},
        10_400_000,
        7_500_000,
    )

    assert report is not None
    assert report.startswith(
        "<b>Informe del último asalto; Destrucción droide – Guild</b>\n15/11/2026"
    )
    assert report.splitlines()[2] == (
        "Hicimos <b>3.000.000 puntos MÁS</b> que en el asalto anterior, "
        "logrando un total de <b>28.000.000 puntos</b>."
    )
    assert "2 (67%) han llegado a los 10,4M requeridos." not in report
    assert "<b>1 (33%)</b> han llegado a los 10,4M requeridos." in report
    assert "por quienes no llegan a los 10,4M: 2" in report
    assert "<b>Con 2 reliquias subidas</b>: Beta" in report
    assert "Beta" in report
    assert "Gamma" not in report.split(
        "Jugadores que no han llegado a 7,5M",
        1,
    )[1]


def test_raid_name_derivation():
    assert raid_name("order66") == "La venganza de los Sith"
    assert raid_name("droiddestruction") == "Destrucción droide"
    assert raid_name("unknown_raid") == "Unknown Raid"


def test_raid_threshold_parser():
    assert parse_raid_threshold("10,4M") == 10_400_000
    assert parse_raid_threshold("7.5M") == 7_500_000
    assert parse_raid_threshold("10400000") == 10_400_000


def test_discord_mentions_use_native_format():
    rows = [
        RaidHistoryRow("2026-11-15", "1", "Alpha", "order66", 7_000_000, 8, "", "Guild"),
        RaidHistoryRow("2026-11-09", "1", "Alpha", "order66", 8_000_000, 8, "", "Guild"),
    ]
    report = render_raid_report(
        "Guild",
        rows,
        {"alpha": "<@123456>"},
        10_400_000,
        7_500_000,
        "discord",
    )
    assert report is not None
    assert "Alpha <@123456>" in report
    assert "Alpha @123456" not in report


def test_raid_report_shows_points_decrease():
    rows = [
        RaidHistoryRow("2026-11-15", "1", "Alpha", "order66", 7_000_000, 8, "", "Guild"),
        RaidHistoryRow("2026-11-09", "1", "Alpha", "order66", 8_000_000, 8, "", "Guild"),
    ]
    report = render_raid_report(
        "Guild",
        rows,
        {},
        10_400_000,
        7_500_000,
        "discord",
    )

    assert report is not None
    assert report.splitlines()[2] == (
        "Hicimos **1.000.000 puntos MENOS** que en el asalto anterior, "
        "logrando un total de **7.000.000 puntos**."
    )


def test_history_keeps_former_members_for_totals_without_exposing_ids(monkeypatch):
    history = [
        ["date", "member_id", "member_name", "raid_id", "score", "relic_levels", "guild_id", "guild_name"],
        ["2026-11-15", "former-secret-id", "", "droiddestruction", "5000000", "100", "g1", "Guild"],
        ["2026-11-15", "active-id", "Active Member", "droiddestruction", "8000000", "100", "g1", "Guild"],
        ["2026-11-09", "former-secret-id", "", "droiddestruction", "4000000", "100", "g1", "Guild"],
    ]

    def fake_read_values_cached(_ss, sheet_name):
        assert sheet_name == raid_report.RAID_HISTORY_SHEET
        return history[0], history[1:]

    monkeypatch.setattr(raid_report, "read_values_cached", fake_read_values_cached)
    rows = read_raid_history_rows(object(), "g1", "Guild")
    report = render_raid_report(
        "Guild",
        rows,
        {},
        10_400_000,
        7_500_000,
    )
    assert report is not None
    assert "Hicimos <b>9.000.000 puntos MÁS</b>" in report
    assert "<b>13.000.000 puntos</b>" in report
    assert "former-secret-id" not in report


def test_new_member_is_not_counted_as_relic_gain():
    rows = [
        RaidHistoryRow("2026-11-15", "returning-id", "Returning", "droiddestruction", 5_000_000, 9, "", "Guild"),
        RaidHistoryRow("2026-11-15", "new-id", "New Member", "droiddestruction", 5_000_000, 20, "", "Guild"),
        RaidHistoryRow("2026-11-09", "returning-id", "Returning", "droiddestruction", 5_000_000, 8, "", "Guild"),
    ]
    report = render_raid_report("Guild", rows, {}, 10_400_000, 7_500_000)

    assert report is not None
    assert "por quienes no llegan a los 10,4M: 1" in report
    assert "<b>Con 1 reliquia subida</b>: Returning" in report
    relic_section = report.split(
        "Reliquias subidas de quienes no han llegado a los 10,4M",
        1,
    )[1].split("Jugadores que no han llegado", 1)[0]
    assert "New Member" not in relic_section
