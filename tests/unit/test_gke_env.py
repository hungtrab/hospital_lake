import stat

import pytest

from scripts import gke_env


def test_settings_file_has_every_secret_and_is_private(tmp_path, capsys):
    out = tmp_path / "gke.env"
    assert gke_env.main(["--project", "my-project-1", "--web-ip", "34.1.2.3",
                         "--start-date", "2026-12-15", "--out", str(out)]) == 0
    values = dict(line.split("=", 1) for line in out.read_text().splitlines())
    assert values["GKE_WEB_HOST"] == "34-1-2-3.sslip.io"
    assert all(len(values[name]) >= 32 for name in gke_env.SECRETS)
    assert len({values[name] for name in gke_env.SECRETS}) == len(gke_env.SECRETS)
    assert stat.S_IMODE(out.stat().st_mode) == 0o600
    assert values["HOSPITAL_WEB_PASSWORD"] not in capsys.readouterr().out


def test_existing_file_is_never_overwritten(tmp_path):
    out = tmp_path / "gke.env"
    out.write_text("GKE_PROJECT=keep\n")
    gke_env.main(["--project", "my-project-1", "--web-ip", "34.1.2.3", "--out", str(out)])
    assert out.read_text() == "GKE_PROJECT=keep\n"


@pytest.mark.parametrize("project, ip", [("Bad_Project", "34.1.2.3"), ("my-project-1", "not-an-ip")])
def test_bad_input_fails(project, ip):
    with pytest.raises(ValueError):
        gke_env.settings(project, ip, "2026-12-15")
