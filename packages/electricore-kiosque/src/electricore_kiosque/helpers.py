"""Helpers partagés par les notebooks Kiosque : clé API → client `electricore-client`.

Zéro secret côté serveur (ADR-0057) : la clé vit dans la session navigateur du
notebook, jamais stockée ici. Un notebook appelle directement une fonction
`recuperer_*(cle)` — elle ouvre et referme son propre client (`construire_client`/
`construire_client_arrow`, toujours publics pour les cas qui ont besoin du client
nu) — toute la logique de fetch/erreur/cycle de vie vit ici pour que le notebook
reste de la présentation pure au-dessus des helpers (voir `exports.py`).

Les relevés, flux bruts et le cœur de la déclaration CTA passent par `ElectricoreArrowClient` (extra `[arrow]`,
amendement 2026-08-24 à l'ADR-0057) : polars entre dans le Kiosque via cet extra
public du client, jamais via le moteur `electricore`.
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from datetime import date, timedelta

import httpx
from electricore_client import ContractVersionError, ElectricoreClient, IngestionEnCours

# Ré-export explicite (#708) : refus métier du client (422 `precondition`), affiché tel
# quel par le notebook — `str(exc)` est le motif de l'API. Pas une `ServiceIndisponible`.
from electricore_client import PreconditionNonRemplie as PreconditionNonRemplie
from electricore_client.arrow import ElectricoreArrowClient

from electricore_kiosque.config import api_url

_STATUTS_CLE_REFUSEE = {401, 403}
# Portée volontairement étroite : « API injoignable » = on n'a jamais établi la
# connexion (#722). Une erreur APRÈS connexion (ReadTimeout sur un gros flux,
# RemoteProtocolError…) n'est pas la même histoire et remonte telle quelle —
# à élargir le jour où l'une d'elles se voit vraiment en prod.
_ERREURS_CONNEXION = (httpx.ConnectError, httpx.ConnectTimeout)

# Bandeau « vue tronquée » (relevés + flux bruts, #720/#721) : plafond dur côté
# kiosque, jamais de transfert du mart/table entier (la déclaration CTA en est exemptée :
# grain RSC × mois des seuls trimestres terminés, volume borné par construction). Heuristique de troncature
# volontairement simple : lignes retournées >= la limite ⇒ probablement tronqué
# (faux positif possible si la source contient exactement ce compte, sans
# conséquence pratique). Partagée entre `recuperer_releves` et `recuperer_flux` :
# même risque (fuite d'un flux entier), même garde-fou.
LIMITE_LIGNES = 10_000


class CleApiRefusee(Exception):
    """La clé API saisie est invalide ou révoquée — message actionnable, pas de stacktrace."""

    def __init__(self) -> None:
        super().__init__("Clé API refusée : contacte ton admin.")


class TableFluxAbsente(Exception):
    """La table de flux demandée n'existe pas sur cette box — message propre, pas de 404 brut."""

    def __init__(self, table: str) -> None:
        super().__init__(f"Table de flux « {table} » absente de cette box.")


class ServiceIndisponible(Exception):
    """L'API `electricore` est momentanément inutilisable — message actionnable, pas de stacktrace.

    Une seule classe pour trois causes opérationnelles (#722) : ingestion en cours
    (`IngestionEnCours`), API injoignable (`httpx.ConnectError`/`ConnectTimeout`),
    versions client/serveur désynchronisées (`ContractVersionError`). Le notebook
    les rattrape et les affiche identiquement (`mo.md(f"⚠️ **{exc}**")`) — un seul
    message par cause suffit, pas besoin d'une hiérarchie.

    `PreconditionNonRemplie` n'en est pas : un refus métier (ex. trimestre de
    déclaration CTA non terminé, #708) n'est pas une indisponibilité. Elle est
    ré-exportée telle quelle (voir plus bas) et le notebook l'affiche avec le
    motif de l'API, qui dit déjà quoi faire.
    """


_MSG_INGESTION_EN_COURS = "Ingestion en cours côté serveur — réessaie dans quelques minutes."
_MSG_API_INJOIGNABLE = "L'API est injoignable — vérifie l'URL ou contacte ton admin."
_MSG_VERSIONS_DESYNCHRONISEES = "Le kiosque et l'API ne parlent plus la même version — préviens ton admin."


def fenetre_dernier_mois(aujourdhui: date | None = None) -> tuple[str, str]:
    """Fenêtre par défaut de l'onglet Relevés : le dernier mois calendaire complet.

    `aujourdhui` injectable pour les tests ; par défaut `date.today()`. Le mois
    en cours est volontairement exclu (incomplet) — on montre le dernier mois
    plein, resserrable ensuite via les filtres.
    """
    aujourdhui = aujourdhui or date.today()
    fin = aujourdhui.replace(day=1) - timedelta(days=1)
    debut = fin.replace(day=1)
    return debut.isoformat(), fin.isoformat()


@contextmanager
def _traduire_erreurs_api() -> Iterator[None]:
    """Erreurs du client → exceptions affichables du kiosque (une seule table de traduction).

    Une `httpx.HTTPStatusError` hors 401/403 est relancée telle quelle : à l'appelant
    d'en traduire d'autres (ex. 404 → `TableFluxAbsente`).
    """
    try:
        yield
    except _ERREURS_CONNEXION as exc:
        raise ServiceIndisponible(_MSG_API_INJOIGNABLE) from exc
    except IngestionEnCours as exc:
        raise ServiceIndisponible(_MSG_INGESTION_EN_COURS) from exc
    except ContractVersionError as exc:
        raise ServiceIndisponible(_MSG_VERSIONS_DESYNCHRONISEES) from exc
    except httpx.HTTPStatusError as exc:
        if exc.response.status_code in _STATUTS_CLE_REFUSEE:
            raise CleApiRefusee() from exc
        raise


def construire_client(cle: str, *, http_client: httpx.Client | None = None) -> ElectricoreClient:
    """Client `electricore-client` configuré depuis une clé saisie + `KIOSQUE__API_URL`."""
    return ElectricoreClient(url=api_url(), api_key=cle, http_client=http_client)


def construire_client_arrow(cle: str, *, http_client: httpx.Client | None = None) -> ElectricoreArrowClient:
    """Client Arrow (`electricore-client[arrow]`) configuré depuis une clé saisie + `KIOSQUE__API_URL`.

    Même seam que `construire_client` — injection de `http_client` pour les tests.
    """
    return ElectricoreArrowClient(url=api_url(), api_key=cle, http_client=http_client)


def recuperer_meta_periodes(cle: str, *, http_client: httpx.Client | None = None) -> list[dict]:
    """Méta-périodes mensuelles (facturation), aplaties en lignes tabulaires pour l'UI.

    `releves_utilises` (trace d'index imbriquée) est exclu : la table Kiosque
    reste plate — les néophytes consultent des montants/consos, pas la trace
    légale détaillée.

    Ouvre et referme son propre client (context manager `ElectricoreClient`) :
    le kiosque est un process long-vécu multi-visiteurs, chaque appel referme
    sa connexion plutôt que de laisser trainer un pool par entrée de clé.

    Raises:
        CleApiRefusee: clé API invalide ou révoquée (401/403 côté API).
        ServiceIndisponible: ingestion en cours, API injoignable, ou versions
            client/serveur désynchronisées.
        config.ApiUrlManquante: `KIOSQUE__API_URL` absente (via `construire_client`).
    """
    with construire_client(cle, http_client=http_client) as client, _traduire_erreurs_api():
        with client.meta_periodes() as stream:
            return [ligne.model_dump(exclude={"releves_utilises"}) for ligne in stream]


def recuperer_releves(
    cle: str,
    *,
    prm: str | None = None,
    debut: str | None = None,
    fin: str | None = None,
    http_client: httpx.Client | None = None,
) -> tuple[list[dict], bool]:
    """Mart de relevés canonique harmonisé (ADR-0029), plafonné à `LIMITE_LIGNES`.

    Retourne `(lignes, tronque)` — `tronque=True` quand la limite dure a été
    atteinte : le notebook affiche alors un bandeau « resserre tes filtres ».
    Jamais de transfert du mart entier (#720).

    Ouvre et referme son propre client (même patron que `recuperer_meta_periodes`).

    Raises:
        CleApiRefusee: clé API invalide ou révoquée (401/403 côté API).
        ServiceIndisponible: ingestion en cours ou API injoignable (traduction commune
            `_traduire_erreurs_api` ; cet endpoint Arrow n'a pas de garde de version).
        config.ApiUrlManquante: `KIOSQUE__API_URL` absente (via `construire_client_arrow`).
    """
    with construire_client_arrow(cle, http_client=http_client) as client, _traduire_erreurs_api():
        df = client.releves(prm=prm, debut=debut, fin=fin, limit=LIMITE_LIGNES)
    lignes = df.to_dicts()
    return lignes, len(lignes) >= LIMITE_LIGNES


def recuperer_flux(
    cle: str,
    table: str,
    *,
    prm: str | None = None,
    http_client: httpx.Client | None = None,
) -> tuple[list[dict], bool]:
    """Contenu brut d'une table de flux Enedis, fidèle à la source (pas d'harmonisation).

    Plafonné à `LIMITE_LIGNES`, même garde-fou que `recuperer_releves` — une table
    de flux brute peut être aussi volumineuse que le mart. Retourne `(lignes,
    tronque)` — `tronque=True` quand la limite dure a été atteinte.

    Ouvre et referme son propre client (même patron que `recuperer_meta_periodes`).

    Raises:
        CleApiRefusee: clé API invalide ou révoquée (401/403 côté API).
        TableFluxAbsente: la table n'existe pas sur cette box (404 côté API).
        ServiceIndisponible: ingestion en cours ou API injoignable (même traduction
            commune que `recuperer_releves`).
        config.ApiUrlManquante: `KIOSQUE__API_URL` absente (via `construire_client_arrow`).
    """
    with construire_client_arrow(cle, http_client=http_client) as client:
        try:
            with _traduire_erreurs_api():
                df = client.flux(table, prm=prm, limit=LIMITE_LIGNES)
        except httpx.HTTPStatusError as exc:
            if exc.response.status_code == 404:
                raise TableFluxAbsente(table) from exc
            raise
    lignes = df.to_dicts()
    return lignes, len(lignes) >= LIMITE_LIGNES


def recuperer_declaration_cta(cle: str, *, http_client: httpx.Client | None = None) -> list[dict]:
    """Déclaration CTA parc entier (#708, ADR-0058) : grain RSC × mois, trimestres terminés.

    Chaque ligne porte `source_hash`, `empreinte_trimestre` et `version_empreinte` —
    calculées côté API, jamais ici. Volume borné (un an ≈ quelques milliers de lignes),
    pas de plafond `LIMITE_LIGNES`.

    Raises:
        CleApiRefusee, ServiceIndisponible, config.ApiUrlManquante : voir `_traduire_erreurs_api`.
    """
    with construire_client_arrow(cle, http_client=http_client) as client, _traduire_erreurs_api():
        return client.declaration_cta().to_dicts()


def _joindre(valeur):
    """Liste de valeurs simples → texte « a, b » ; le reste (`trous`, liste d'objets) passe tel quel."""
    if isinstance(valeur, list) and not any(isinstance(v, dict) for v in valeur):
        return ", ".join(map(str, valeur))
    return valeur


def recuperer_sante(
    cle: str, *, mois: str | None = None, http_client: httpx.Client | None = None
) -> tuple[str, list[dict]]:
    """Signalements du mois (#791, ADR-0060), une ligne plate par signalement.

    Rend `(mois servi, lignes)` — `mois=None` : l'API choisit le dernier mois disponible.
    Chaque ligne : `code`, `sujet` (son type), les champs du sujet, puis les chiffres
    mesurés en colonnes ; toutes les lignes ont les mêmes colonnes (absent → `None`).
    Une liste de valeurs simples (`dates_bornes`) est jointe par une virgule.
    Présentation pure : aucune gravité, aucun tri métier, rien n'est calculé ici.

    Raises:
        CleApiRefusee, ServiceIndisponible, config.ApiUrlManquante : voir `_traduire_erreurs_api`.
    """
    with construire_client(cle, http_client=http_client) as client, _traduire_erreurs_api():
        sante = client.sante(mois=mois)
    lignes = [
        {
            "code": s.code,
            "sujet": s.sujet.type,
            **s.sujet.model_dump(mode="json", exclude={"type"}, exclude_none=True),
            **{k: _joindre(v) for k, v in s.mesures.items()},
        }
        for s in sante.signalements
    ]
    colonnes = dict.fromkeys(k for ligne in lignes for k in ligne)
    return sante.mois.isoformat(), [{k: ligne.get(k) for k in colonnes} for ligne in lignes]


def telecharger_declaration_cta(cle: str, trimestre: str, *, http_client: httpx.Client | None = None) -> bytes:
    """Octets du XLSX de déclaration servi par l'API pour `trimestre` — le même document que le bot.

    Raises:
        PreconditionNonRemplie: trimestre non terminé (422 `precondition`, motif de l'API).
        CleApiRefusee, ServiceIndisponible,
        config.ApiUrlManquante : voir `_traduire_erreurs_api`.
    """
    with construire_client(cle, http_client=http_client) as client, _traduire_erreurs_api():
        return client.declaration_cta_xlsx(trimestre)
