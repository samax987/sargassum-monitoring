"""Tests du controle « echec de simulation » du watchdog (sargassum_healthcheck.check_sim_failure)."""
from datetime import datetime, timedelta, timezone

import pytest

import sargassum_healthcheck as hc


def _il_y_a(heures: float) -> str:
    return (datetime.now(timezone.utc) - timedelta(hours=heures)).strftime("%Y-%m-%dT%H:%M:%SZ")


@pytest.fixture
def journal(tmp_path, monkeypatch):
    f = tmp_path / "echecs_simulation.log"
    monkeypatch.setattr(hc, "ECHECS_SIM_LOG", f)
    return f


def test_sans_journal_tout_va_bien(journal):
    assert hc.check_sim_failure()[0] is True


def test_echec_recent_declenche(journal):
    journal.write_text(_il_y_a(30) + "\n" + _il_y_a(0.5) + "\n")
    ok, msg = hc.check_sim_failure()
    assert ok is False and "0.5h" in msg


def test_echec_ancien_ne_declenche_plus(journal):
    # Echec a 12h, succes a 18h : au controle de 18h30 l'echec a 6,5 h, c'est retabli
    journal.write_text(_il_y_a(6.5) + "\n")
    assert hc.check_sim_failure()[0] is True


def test_ligne_illisible_ne_plante_pas(journal):
    journal.write_text("n importe quoi\n\n" + _il_y_a(1) + "\n")
    assert hc.check_sim_failure()[0] is False
    journal.write_text("n importe quoi\n")
    assert hc.check_sim_failure()[0] is True


def test_le_controle_est_branche(journal):
    assert any(f is hc.check_sim_failure for _, f, _ in hc.CHECKS)


# ── Controle de la note en parallele (check_note_vent) ──

def _base_note(tmp_path, created_at=None, table=True):
    import sqlite3
    conn = sqlite3.connect(tmp_path / "n.db")
    if table:
        conn.execute("CREATE TABLE note_vent_parallele (created_at TEXT)")
        if created_at:
            conn.execute("INSERT INTO note_vent_parallele VALUES (?)", (created_at,))
    return conn


def test_note_vent_recente_ok(tmp_path):
    # Juste avant le passage du lendemain, puis apres UN passage manque : toujours bon
    assert hc.check_note_vent(_base_note(tmp_path, _il_y_a(23.9)))[0] is True
    assert hc.check_note_vent(_base_note(tmp_path / "..", _il_y_a(47)))[0] is True


def test_note_vent_deux_passages_manques_declenche(tmp_path):
    ok, msg = hc.check_note_vent(_base_note(tmp_path, _il_y_a(51)))
    assert ok is False and "51h" in msg and "sans effet" in msg


def test_note_vent_table_absente_ou_vide_declenche(tmp_path):
    assert hc.check_note_vent(_base_note(tmp_path, table=False))[0] is False
    (tmp_path / "v").mkdir()
    assert hc.check_note_vent(_base_note(tmp_path / "v"))[0] is False


def test_note_vent_est_branchee():
    assert any(f is hc.check_note_vent for _, f, _ in hc.CHECKS)


# ── Controle des webcams (check_webcams) ──────────────────────────────────────

from PIL import Image


def _image(chemin, noire: bool = False, graine: int = 1) -> None:
    """Ecrit une image de test : noire, ou un degrade contraste (different selon la graine)."""
    chemin.parent.mkdir(parents=True, exist_ok=True)
    im = Image.new("L", (64, 64), 20)
    if not noire:
        im.putdata([(x * graine * 7 + y * 3) % 256 for y in range(64) for x in range(64)])
    im.save(chemin, "JPEG")


@pytest.fixture
def cams(tmp_path, monkeypatch):
    """Dossier de captures vide, une seule camera surveillee, horloge fixee a 15h00 UTC le 10/06."""
    monkeypatch.setattr(hc, "CAPTURES_DIR", tmp_path)
    monkeypatch.setattr(hc, "WEBCAMS_SURVEILLEES", [("Ile", "Cam")])
    monkeypatch.setattr(hc, "now_utc", lambda: datetime(2026, 6, 10, 15, 0, tzinfo=timezone.utc))
    return tmp_path / "Ile" / "Cam"


def test_webcam_saine(cams):
    _image(cams / "2026-06-09" / "2026-06-09_14-00.jpg", graine=1)
    _image(cams / "2026-06-10" / "2026-06-10_14-00.jpg", graine=2)
    assert hc.check_webcams()[0] is True


def test_webcam_image_du_jour_absente(cams):
    _image(cams / "2026-06-09" / "2026-06-09_14-00.jpg")
    ok, msg = hc.check_webcams()
    assert ok is False and "pas d'image du 2026-06-10" in msg


def test_webcam_avant_la_capture_on_attend_celle_de_la_veille(cams, monkeypatch):
    # A 13h00 UTC la capture du jour n'a pas encore eu lieu : l'image d'hier suffit
    _image(cams / "2026-06-09" / "2026-06-09_14-00.jpg")
    monkeypatch.setattr(hc, "now_utc", lambda: datetime(2026, 6, 10, 13, 0, tzinfo=timezone.utc))
    assert hc.check_webcams() == (True, "OK (1 cameras, derniere image lisible)")


def test_webcam_noire(cams):
    _image(cams / "2026-06-10" / "2026-06-10_14-00.jpg", noire=True)
    ok, msg = hc.check_webcams()
    assert ok is False and "noire" in msg


def test_webcam_figee(cams):
    _image(cams / "2026-06-09" / "2026-06-09_14-00.jpg", graine=3)
    _image(cams / "2026-06-10" / "2026-06-10_14-00.jpg", graine=3)
    ok, msg = hc.check_webcams()
    assert ok is False and "figee" in msg


def test_webcam_fichier_illisible(cams):
    f = cams / "2026-06-10" / "2026-06-10_14-00.jpg"
    f.parent.mkdir(parents=True)
    f.write_bytes(b"pas une image")
    ok, msg = hc.check_webcams()
    assert ok is False and "illisible" in msg


def test_webcam_hors_fenetre_rappel_sans_alerte(cams, monkeypatch):
    # A 21h00 UTC la panne dure toujours, mais on n'alerte plus : le message garde le probleme
    _image(cams / "2026-06-10" / "2026-06-10_14-00.jpg", noire=True)
    monkeypatch.setattr(hc, "now_utc", lambda: datetime(2026, 6, 10, 21, 0, tzinfo=timezone.utc))
    ok, msg = hc.check_webcams()
    assert ok is True and msg.startswith(hc.RAPPEL) and "noire" in msg


def test_retablissement_cite_le_probleme_qui_demeure():
    assert "Toutes les verifications sont OK" in hc.format_recovery([])
    msg = hc.format_recovery([{"label": "Webcams", "msg": "⚠️ Cam : image noire"}])
    assert "Toutes les verifications sont OK" not in msg and "image noire" in msg
