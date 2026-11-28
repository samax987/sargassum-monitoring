#!/usr/bin/env python3
"""
sargassum_healthcheck.py
========================
Watchdog horaire du systeme sargassum.

Verifie 4 indicateurs cles et envoie une alerte Telegram si l'un d'eux
est defaillant. Anti-spam : un meme type d'alerte n'est envoye qu'une fois
toutes les 6 heures (jusqu'a resolution).

Verifications
-------------
  1. Dernier run cron  : copernicus_currents.collected_at < 8h
  2. Dernier scoring   : beach_risk_scores.computed_at < 8h
  3. Derniere drift sim : drift_predictions.simulated_at < 24h
  4. Dashboard Streamlit : HTTP GET localhost:8501/_stcore/health
  5. Echec de simulation : une ligne recente dans logs/echecs_simulation.log
     (ecrit par sargassum_run_linux.sh a chaque simulation ratee, jamais efface)
  6. Note en parallele : note_vent_parallele.created_at < 50h
     (sarga_note_vent.py, cron quotidien 13h40 UTC ; experience jamais affichee)
  7. Webcams de verite : l'image du jour existe, n'est ni noire ni figee
     (capture a 14h00 UTC ; alerte une fois par jour, entre 14h30 et 20h30 UTC)

Usage
-----
  python sargassum_healthcheck.py             # verification standard
  python sargassum_healthcheck.py --test      # envoie un message de test
  python sargassum_healthcheck.py --status    # affiche l'etat sans alerter
  python sargassum_healthcheck.py --force     # alerte meme si rien n'a change

Cron suggere
------------
  30 * * * * cd /opt/sargassum && venv/bin/python3 sargassum_healthcheck.py >> logs/healthcheck.log 2>&1
"""

import hashlib
import os
import sqlite3
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests
from PIL import Image, ImageStat


# ── Configuration ──────────────────────────────────────────────────────────────

DB_PATH = Path(__file__).parent / "sargassum_data.db"
ENV_PATH = Path(__file__).parent / ".env"

# Seuils de fraicheur (en heures) avant declenchement d'alerte
THRESHOLDS = {
    'last_cron': 7,     # cron tourne toutes les 6h, marge 1h
    'last_scoring':   8,    # beaches.py tourne dans le cron
    'last_drift':     24,   # drift peut echouer 1 fois sans paniquer
    'last_news':      48,   # scraper tourne 1x/jour
    'anfc_max_age':   24,   # alerte si anfc indispo et fallback nrt utilise depuis 24h+
    # sarga_note_vent.py tourne 1x/jour : 50 h = deux passages manques de suite.
    # Un seul jour sans satellite (serveur NOAA en panne) ne declenche donc rien.
    'note_vent':      50,
}

# Journal des simulations ratees (une date ISO par ligne, ajout seul)
ECHECS_SIM_LOG = Path(__file__).parent / "logs" / "echecs_simulation.log"
# Un echec compte tant qu'il a moins de 6 h : c'est l'intervalle entre deux
# passages. Un echec isole donne donc UNE alerte, puis « systeme retabli » au
# passage reussi suivant. Avant le 2026-11-14 il fallait ~4 echecs de suite
# (derive de plus de 24 h) pour qu'une alerte parte.
ECHEC_SIM_FENETRE_H = 6

# ── Webcams ──
CAPTURES_DIR = Path(__file__).parent / "captures"
# Seules les cameras qui servent (ou serviront) de verite terrain sont surveillees.
WEBCAMS_SURVEILLEES = [("Saint-Barth", "Flamand_Beach"), ("Saint-Barth", "Baie_Saint-Jean")]
# Ecart-type des gris sous lequel l'image est « noire ou unie ». Mesure le 2026-11-28 sur
# 256 images par camera : rade de Gustavia morte = 2,4 a 2,8 ; pire image reelle = 19,3.
WEBCAM_CONTRASTE_MIN = 10.0
# La capture tourne a 14h00 UTC. Un probleme n'est « en echec » que de 14h30 a 20h30 UTC :
# cela donne UNE alerte par jour tant que la panne dure, au lieu d'une toutes les 6 h.
# Le reste du temps le probleme reste affiche (--status) avec le prefixe RAPPEL.
WEBCAM_FENETRE_UTC = (14.5, 20.5)
RAPPEL = "⚠️"

# URL du dashboard a verifier
DASHBOARD_URL = "http://localhost:8501/_stcore/health"

# Anti-spam : delai minimum entre 2 alertes du meme type (heures)
ALERT_COOLDOWN_H = 6


# ── Chargement .env ────────────────────────────────────────────────────────────

def _load_env(path: Path) -> dict:
    env = {}
    if not path.exists():
        return env
    for line in path.read_text().splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            k, _, v = line.partition("=")
            env[k.strip()] = v.strip()
    return env


_env = _load_env(ENV_PATH)


def _get(key: str, default: str = "") -> str:
    return os.environ.get(key) or _env.get(key) or default


TELEGRAM_TOKEN = _get("TELEGRAM_TOKEN")
TELEGRAM_CHAT = _get("TELEGRAM_CHAT")


# ── Initialisation de la table d'etat ──────────────────────────────────────────

def init_db() -> sqlite3.Connection:
    """Cree la table healthcheck_state si elle n'existe pas."""
    conn = sqlite3.connect(DB_PATH)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS healthcheck_state (
            id           INTEGER PRIMARY KEY AUTOINCREMENT,
            checked_at   TEXT NOT NULL,
            sent_at      TEXT,
            status       TEXT NOT NULL,     -- 'ok' ou 'fail'
            failures     TEXT,              -- JSON des checks echoues
            payload_hash TEXT
        )
    """)
    conn.commit()
    return conn


# ── Verifications ──────────────────────────────────────────────────────────────

def now_utc() -> datetime:
    return datetime.now(timezone.utc)


def _hours_since(iso_str: str) -> float:
    """Convertit un timestamp ISO en heures ecoulees depuis maintenant."""
    if not iso_str:
        return float('inf')
    dt = datetime.fromisoformat(iso_str.replace('Z', '+00:00'))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    delta = now_utc() - dt
    return delta.total_seconds() / 3600


def check_last_cron(conn: sqlite3.Connection) -> tuple[bool, str]:
    """Verifie que le cron a tourne recemment."""
    cur = conn.execute("SELECT MAX(collected_at), dataset FROM copernicus_currents WHERE collected_at = (SELECT MAX(collected_at) FROM copernicus_currents)")
    row = cur.fetchone()
    if not row or not row[0]:
        return False, "Aucune donnee dans copernicus_currents"
    last, dataset = row
    age_h = _hours_since(last)
    threshold = THRESHOLDS['last_cron']
    # Tag court selon le dataset utilise (anfc = nominal, nrt = fallback)
    tag = "anfc" if dataset and "anfc" in dataset else ("nrt" if dataset and "nrt" in dataset else "?")
    if age_h > threshold:
        return False, f"Dernier cron il y a {age_h:.1f}h (seuil: {threshold}h, source={tag})"
    return True, f"OK ({age_h:.1f}h, source={tag})"


def check_anfc_health(conn: sqlite3.Connection) -> tuple[bool, str]:
    """Verifie que anfc (dataset nominal haute resolution) est utilise recemment.

    Si on est en fallback nrt depuis trop longtemps, c'est qu'anfc a un probleme
    qui merite une investigation (auth, dataset retire, maintenance Mercator, etc.)."""
    cur = conn.execute("SELECT MAX(collected_at) FROM copernicus_currents WHERE dataset LIKE '%anfc%'")
    last = cur.fetchone()[0]
    if not last:
        # Aucune entree anfc historique : peut-etre nouveau systeme, on tolere
        return True, "Aucune entree anfc en BD (premier lancement ?)"
    age_h = _hours_since(last)
    threshold = THRESHOLDS['anfc_max_age']
    if age_h > threshold:
        return False, f"anfc inutilise depuis {age_h:.1f}h (seuil: {threshold}h) - fallback nrt actif"
    return True, f"OK ({age_h:.1f}h)"


def check_last_scoring(conn: sqlite3.Connection) -> tuple[bool, str]:
    """Verifie que les scores de plages sont a jour."""
    cur = conn.execute("SELECT MAX(computed_at) FROM beach_risk_scores")
    last = cur.fetchone()[0]
    if not last:
        return False, "Aucun score calcule"
    age_h = _hours_since(last)
    threshold = THRESHOLDS['last_scoring']
    if age_h > threshold:
        return False, f"Dernier scoring il y a {age_h:.1f}h (seuil: {threshold}h)"
    return True, f"OK ({age_h:.1f}h)"


def check_last_drift(conn: sqlite3.Connection) -> tuple[bool, str]:
    """Verifie que la simulation OpenDrift a tourne recemment."""
    cur = conn.execute("SELECT MAX(simulated_at) FROM drift_predictions")
    last = cur.fetchone()[0]
    if not last:
        return False, "Aucune simulation drift"
    age_h = _hours_since(last)
    threshold = THRESHOLDS['last_drift']
    if age_h > threshold:
        return False, f"Derniere simulation OpenDrift il y a {age_h:.1f}h (seuil: {threshold}h)"
    return True, f"OK ({age_h:.1f}h)"


def check_sim_failure() -> tuple[bool, str]:
    """Signale une simulation ratee dans les ECHEC_SIM_FENETRE_H dernieres heures."""
    if not ECHECS_SIM_LOG.exists():
        return True, "OK (aucun echec enregistre)"
    recents = []
    for ligne in ECHECS_SIM_LOG.read_text().splitlines()[-50:]:
        try:
            age_h = _hours_since(ligne.strip())
        except ValueError:
            continue   # ligne illisible : on l'ignore, on ne plante pas le watchdog
        if 0 <= age_h < ECHEC_SIM_FENETRE_H:
            recents.append(age_h)
    if recents:
        return False, (f"Simulation ratee il y a {min(recents):.1f}h "
                       f"(voir logs/cron.log ; les scores viennent de la derive precedente)")
    return True, "OK (aucun echec recent)"


def check_note_vent(conn: sqlite3.Connection) -> tuple[bool, str]:
    """Verifie que la note en parallele (sarga_note_vent.py) est calculee chaque jour."""
    suffixe = "experience sans effet sur la carte ni les alertes ; voir logs/note_vent.log"
    try:
        last = conn.execute("SELECT MAX(created_at) FROM note_vent_parallele").fetchone()[0]
    except sqlite3.Error as e:
        # Une lecture en echec n'est pas « rien a signaler » : on le dit
        return False, f"Table note_vent_parallele illisible ({type(e).__name__}) — {suffixe}"
    if not last:
        return False, f"Aucun calcul enregistre — {suffixe}"
    age_h = _hours_since(last)
    threshold = THRESHOLDS['note_vent']
    if age_h > threshold:
        return False, f"Dernier calcul il y a {age_h:.0f}h (seuil: {threshold}h) — {suffixe}"
    return True, f"OK ({age_h:.1f}h)"


def _probleme_webcam(ile: str, nom: str) -> str | None:
    """Renvoie le probleme de la derniere image d'une camera, ou None si elle est saine."""
    # Avant 14h30 UTC l'image attendue est celle de la veille
    attendu = (now_utc() - timedelta(hours=WEBCAM_FENETRE_UTC[0])).strftime("%Y-%m-%d")
    images = sorted((CAPTURES_DIR / ile / nom).glob("*/*.jpg"), key=lambda f: f.name)
    if not images or images[-1].name[:10] < attendu:
        derniere = images[-1].name[:10] if images else "aucune"
        return f"pas d'image du {attendu} (derniere : {derniere})"
    try:
        with Image.open(images[-1]) as im:
            contraste = ImageStat.Stat(im.convert("L")).stddev[0]
    except Exception as e:   # fichier tronque ou qui n'est pas une image
        return f"image illisible ({type(e).__name__})"
    if contraste < WEBCAM_CONTRASTE_MIN:
        return f"image noire ou unie (contraste {contraste:.1f}, seuil {WEBCAM_CONTRASTE_MIN:.0f})"
    veille = [f for f in images if f.name[:10] < images[-1].name[:10]]
    if veille and veille[-1].read_bytes() == images[-1].read_bytes():
        return f"image figee (identique a celle du {veille[-1].name[:10]})"
    return None


def check_webcams() -> tuple[bool, str]:
    """Verifie l'image du jour des webcams de verite : presente, ni noire, ni figee."""
    problemes = [f"{nom} : {pb}" for ile, nom in WEBCAMS_SURVEILLEES
                 if (pb := _probleme_webcam(ile, nom))]
    if not problemes:
        return True, f"OK ({len(WEBCAMS_SURVEILLEES)} cameras, derniere image lisible)"
    texte = " ; ".join(problemes)
    heure = now_utc().hour + now_utc().minute / 60
    if WEBCAM_FENETRE_UTC[0] <= heure < WEBCAM_FENETRE_UTC[1]:
        return False, texte
    return True, f"{RAPPEL} {texte} (rappel chaque jour apres 14h30 UTC)"


def check_dashboard() -> tuple[bool, str]:
    """Verifie que le dashboard Streamlit repond."""
    try:
        resp = requests.get(DASHBOARD_URL, timeout=5)
        if resp.status_code == 200:
            return True, f"OK (HTTP {resp.status_code})"
        return False, f"HTTP {resp.status_code}"
    except requests.RequestException as e:
        return False, f"Inaccessible : {type(e).__name__}"


CHECKS = [
    ('cron',      check_last_cron,    'Pipeline cron (collecte 6h)'),
    ('anfc',      check_anfc_health,  'Source courants anfc (qualite)'),
    ('scoring',   check_last_scoring, 'Scoring plages (beaches.py)'),
    ('drift',     check_last_drift,   'Simulation OpenDrift (5j)'),
    ('sim_echec', check_sim_failure,  'Echec de simulation (dernier passage)'),
    ('dashboard', check_dashboard,    'Dashboard Streamlit :8501'),
    ('note_vent', check_note_vent,    'Note en parallele Flamands (sarga_note_vent.py)'),
    ('webcams',   check_webcams,      'Webcams de verite (image du jour)'),
]


# ── Telegram ───────────────────────────────────────────────────────────────────

def send_telegram(text: str) -> bool:
    """Envoie un message Telegram."""
    if not TELEGRAM_TOKEN or not TELEGRAM_CHAT:
        print("  [WARN] Telegram non configure")
        return False
    url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage"
    try:
        resp = requests.post(url, json={
            'chat_id': TELEGRAM_CHAT,
            'text': text,
            'parse_mode': 'HTML',
            'disable_web_page_preview': True,
        }, timeout=10)
        resp.raise_for_status()
        return True
    except requests.RequestException as e:
        print(f"  [ERROR] Envoi Telegram : {e}")
        return False


def format_alert(failures: list[dict]) -> str:
    """Formate le message d'alerte Telegram."""
    lines = [
        "🚨 <b>SARGASSUM — Alerte systeme</b>",
        "",
        f"{len(failures)} verification(s) en echec :",
        "",
    ]
    for f in failures:
        lines.append(f"  ❌ <b>{f['label']}</b>")
        lines.append(f"     {f['msg']}")
    lines.extend([
        "",
        f"🕐 {now_utc().strftime('%d/%m %H:%M UTC')}",
        f"💻 ssh root@45.55.239.73 → /opt/sargassum/",
    ])
    return "\n".join(lines)


def format_recovery(rappels: list[dict] | None = None) -> str:
    """Message de retablissement quand tout repasse OK.

    `rappels` : controles hors fenetre d'alerte mais toujours en panne (webcams).
    On les cite pour ne pas annoncer « tout est OK » a tort."""
    if rappels:
        corps = ("Plus aucune alerte active. Un probleme connu demeure :\n"
                 + "\n".join(f"  {r['label']} : {r['msg']}" for r in rappels))
    else:
        corps = "Toutes les verifications sont OK."
    return (
        "✅ <b>SARGASSUM — Systeme retabli</b>\n\n"
        f"{corps}\n\n"
        f"🕐 {now_utc().strftime('%d/%m %H:%M UTC')}"
    )


# ── Anti-spam ──────────────────────────────────────────────────────────────────

def should_alert(conn: sqlite3.Connection, current_hash: str,
                 force: bool = False) -> tuple[bool, str]:
    """Determine si on doit envoyer l'alerte (anti-spam)."""
    if force:
        return True, "force"

    cur = conn.execute("""
        SELECT sent_at, payload_hash, status
        FROM healthcheck_state
        WHERE sent_at IS NOT NULL
        ORDER BY id DESC LIMIT 1
    """)
    last = cur.fetchone()
    if not last:
        return True, "premier envoi"

    last_sent, last_hash, last_status = last

    # Si meme set de failures qu'avant
    if last_hash == current_hash:
        age_h = _hours_since(last_sent)
        if age_h < ALERT_COOLDOWN_H:
            return False, f"meme failures, dernier envoi il y a {age_h:.1f}h"
        return True, f"meme failures mais cooldown depasse ({age_h:.1f}h)"

    return True, "nouvelles failures detectees"


# ── Main ───────────────────────────────────────────────────────────────────────

def run_checks(verbose: bool = True) -> tuple[list[dict], list[dict]]:
    """Execute toutes les verifications et retourne (failures, oks)."""
    conn = init_db()
    failures = []
    oks = []

    for key, func, label in CHECKS:
        # Les checks DB prennent conn, les autres rien
        if func in (check_dashboard, check_sim_failure, check_webcams):
            ok, msg = func()
        else:
            ok, msg = func(conn)

        item = {'key': key, 'label': label, 'msg': msg}
        if ok:
            oks.append(item)
            if verbose:
                print(f"  [OK] {label} : {msg}")
        else:
            failures.append(item)
            if verbose:
                print(f"  [FAIL] {label} : {msg}")

    conn.close()
    return failures, oks


def main():
    args = sys.argv[1:]
    is_test = '--test' in args
    is_status = '--status' in args
    is_force = '--force' in args

    print(f"\n=== HealthCheck Sargassum @ {now_utc().strftime('%Y-%m-%d %H:%M UTC')} ===\n")

    if is_test:
        msg = "🧪 <b>SARGASSUM — Test du healthcheck</b>\n\nLe watchdog est operationnel."
        ok = send_telegram(msg)
        print(f"\nTest envoye : {'OK' if ok else 'ECHEC'}")
        return

    failures, oks = run_checks(verbose=True)

    conn = init_db()
    status = 'fail' if failures else 'ok'
    failures_str = ", ".join(f['key'] for f in failures) if failures else ""
    payload_hash = hashlib.md5(failures_str.encode()).hexdigest()

    if is_status:
        print(f"\nStatut : {status.upper()} ({len(failures)}/{len(CHECKS)} en echec)")
        conn.close()
        return

    # Enregistrement de la verification
    sent_at = None

    if failures:
        should, reason = should_alert(conn, payload_hash, force=is_force)
        print(f"\nAlerte ? {'OUI' if should else 'NON'} ({reason})")
        if should:
            msg = format_alert(failures)
            if send_telegram(msg):
                sent_at = now_utc().isoformat()
                print("  → Telegram envoye")
    else:
        # Tout OK : verifier si on doit envoyer un message de recovery
        cur = conn.execute("""
            SELECT status, payload_hash FROM healthcheck_state
            WHERE sent_at IS NOT NULL ORDER BY id DESC LIMIT 1
        """)
        last = cur.fetchone()
        rappels = [o for o in oks if o['msg'].startswith(RAPPEL)]
        # Si la derniere alerte ne portait QUE sur les webcams et que la panne dure,
        # rien n'est retabli : on se tait, le rappel repartira demain a 14h30 UTC.
        webcams_seules = bool(rappels) and last is not None and \
            last[1] == hashlib.md5(b"webcams").hexdigest()
        if last and last[0] == 'fail' and not webcams_seules:
            # Le precedent etait en fail → on annonce le retablissement
            msg = format_recovery(rappels)
            if send_telegram(msg):
                sent_at = now_utc().isoformat()
                print("  → Telegram recovery envoye")
        print("\nTout OK")

    conn.execute("""
        INSERT INTO healthcheck_state (checked_at, sent_at, status, failures, payload_hash)
        VALUES (?, ?, ?, ?, ?)
    """, (now_utc().isoformat(), sent_at, status, failures_str, payload_hash))
    conn.commit()
    conn.close()


if __name__ == "__main__":
    main()
