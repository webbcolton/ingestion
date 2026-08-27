from types import SimpleNamespace

from pipeline.label.providers.cursor import CursorProvider


def test_headless_cursor_call_trusts_workspace(monkeypatch):
    captured = {}

    def fake_run(cmd, **kwargs):
        captured["cmd"] = cmd
        return SimpleNamespace(
            returncode=0,
            stdout='{"result":"{\\"ok\\": true}"}',
            stderr="",
        )

    monkeypatch.setattr("pipeline.label.providers.cursor.subprocess.run", fake_run)

    result = CursorProvider().complete_json("Return JSON.", "Return ok.")

    assert result == {"ok": True}
    assert "--trust" in captured["cmd"]
    assert captured["cmd"][captured["cmd"].index("--mode") + 1] == "ask"
    assert captured["cmd"][-1].endswith("Return ok.")
