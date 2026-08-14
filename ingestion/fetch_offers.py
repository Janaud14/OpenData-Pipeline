import os
import json
import time
import requests
from dotenv import load_dotenv

load_dotenv()

CLIENT_ID = os.getenv("FT_CLIENT_ID")
CLIENT_SECRET = os.getenv("FT_CLIENT_SECRET")

print("ID chargé ?", CLIENT_ID[:12] if CLIENT_ID else "VIDE")
print("SECRET chargé ?", "OK" if CLIENT_SECRET else "VIDE")

# --- 1. Obtenir le token ---
def get_token():
    url = "https://entreprise.francetravail.fr/connexion/oauth2/access_token?realm=/partenaire"
    data = {
        "grant_type": "client_credentials",
        "client_id": CLIENT_ID,
        "client_secret": CLIENT_SECRET,
        "scope": "api_offresdemploiv2 o2dsoffre",
    }
    resp = requests.post(url, data=data)
    if resp.status_code != 200:
        print("STATUS:", resp.status_code)
        print("BODY:", resp.text)
    resp.raise_for_status()
    return resp.json()["access_token"]

# --- 2. Appeler l'API offres (un seul lot de 150 max) ---
def fetch_offers(token, mots_cles="data", start=0, end=149):
    url = "https://api.francetravail.io/partenaire/offresdemploi/v2/offres/search"
    headers = {
        "Authorization": f"Bearer {token}",
        "Range": f"offres {start}-{end}",
    }
    params = {"motsCles": mots_cles}
    resp = requests.get(url, headers=headers, params=params)
    resp.raise_for_status()
    return resp.json()

# --- 3. Pagination : récupérer beaucoup d'offres ---
def fetch_all_offers(token, mots_cles="data", total=1200):
    toutes = []
    step = 150
    for start in range(0, total, step):
        end = start + step - 1
        data = fetch_offers(token, mots_cles=mots_cles, start=start, end=end)
        lot = data.get("resultats", [])
        if not lot:
            break
        toutes.extend(lot)
        print(f"  {len(toutes)} offres cumulées...")
        time.sleep(0.5)
    return toutes

if __name__ == "__main__":
    token = get_token()
    print("Token obtenu ✓")

    offres = fetch_all_offers(token, mots_cles="data", total=1200)
    print(f"TOTAL : {len(offres)} offres récupérées")

    os.makedirs("data/raw", exist_ok=True)
    with open("data/raw/offres_data.json", "w", encoding="utf-8") as f:
        json.dump(offres, f, ensure_ascii=False, indent=2)
    print("Sauvegardé dans data/raw/offres_data.json")