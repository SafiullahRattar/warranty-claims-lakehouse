from warranty_lakehouse.cli import main


def test_generate_writes_extracts_snapshots_and_tsql(tmp_path, capsys):
    assert main(["generate", "--out", str(tmp_path), "--batch", "2"]) == 0

    landing = tmp_path / "landing"
    assert (landing / "crm" / "2026-11-03" / "Case.csv").is_file()
    assert (landing / "hr" / "2026-11-03" / "workers.json").is_file()
    assert (landing / "claimsdb" / "payment.csv").is_file()
    script = (tmp_path / "sqlserver" / "batch_2.sql").read_text(encoding="utf-8")
    assert "UPDATE warranty.claim SET" in script
    assert "late_commit" in capsys.readouterr().out
