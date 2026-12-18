"""Client de la facturiste electricore (httpx + pydantic, sans polars).

`ElectricoreClient` assemble le substrat de transport (`_BaseClient`) et les
méthodes d'endpoint. Ce module reste **polars-free** : le client Arrow
historique vit dans le sous-module `arrow` (extra `[arrow]`), jamais importé
ici au top-level.
"""

from __future__ import annotations

from .models.chronologie import (
    CONTRAT_VERSION_CHRONOLOGIE,
    LigneEvenement,
    LignePeriodeEnergie,
    LigneReleve,
    valider_ligne_chronologie,
)
from .models.etat_enedis import (
    CONTRAT_VERSION_ETAT_ENEDIS,
    EtatEnedis,
    EtatEnedisRequest,
)
from .models.meta_periodes import (
    CONTRAT_VERSION_META_PERIODES,
    PeriodeMeta,
)
from .models.prestations import (
    CONTRAT_VERSION_PRESTATIONS,
    PrestationF15,
)
from .models.provision import (
    CONTRAT_VERSION_PROVISION,
    RapportProvision,
)
from .models.rsc import (
    CONTRAT_VERSION_RSC,
    ResolutionRscRequest,
    ResultatResolutionRsc,
)
from .models.sante import CONTRAT_VERSION_SANTE, Sante
from .models.sorties import (
    CONTRAT_VERSION_SORTIES,
    LigneSortie,
    SortiesRequest,
)
from .models.turpe_variable import (
    CONTRAT_VERSION_TURPE_VARIABLE,
    LigneTurpeVariable,
    ResultatTurpeVariable,
    TurpeVariableRequest,
)
from .streaming import JsonlStream
from .transport import _BaseClient

# Type de ligne résolu par l'union discriminée de la chronologie.
LigneFrise = LigneEvenement | LigneReleve | LignePeriodeEnergie


class ElectricoreClient(_BaseClient):
    """Client synchrone vers une instance de l'API facturiste electricore.

    Construit avec une `url` de base et une `api_key` (en-tête `X-API-Key`).
    Les méthodes de lecture (méta-périodes, chronologie) streament du JSONL ;
    `turpe_variable` est un POST RPC. Le client Arrow (DataFrames polars) est
    fourni séparément via l'extra `[arrow]` (`electricore_client.arrow`).
    """

    def meta_periodes(
        self,
        *,
        mois: str | None = None,
        rsc: list[str] | None = None,
        page_size: int | None = None,
    ) -> JsonlStream[PeriodeMeta]:
        """Flux JSONL typé des méta-périodes mensuelles (contrat v3, ADR-0027/0038).

        Le serveur **streame toutes les lignes** (pas de pagination) ; les
        métadonnées (`contract_version`, `mois` résolu) sont dans les en-têtes
        de réponse, lisibles via le flux retourné. La garde de version est
        appliquée à l'ouverture (`__enter__`).

        Args:
            mois: mois cible `YYYY-MM-DD` (premier du mois) ; `None` → dernier
                mois disponible côté serveur.
            rsc: filtre optionnel sur une liste de `ref_situation_contractuelle`.
            page_size: indication optionnelle de taille de lot serveur (hint).

        Returns:
            Un `JsonlStream[PeriodeMeta]`, à consommer en context-manager :

            ```python
            with client.meta_periodes(mois="2026-05-01") as stream:
                stream.contract_version
                for periode in stream:
                    ...
            ```
        """
        params: dict[str, object] = {}
        if mois is not None:
            params["mois"] = mois
        if rsc:
            params["rsc"] = rsc
        if page_size is not None:
            params["page_size"] = page_size

        return JsonlStream(
            client=self._http,
            method="GET",
            url=f"{self.url}/facturation/meta-periodes",
            params=params or None,
            headers=self._headers,
            validateur=PeriodeMeta.model_validate,
            version_attendue=CONTRAT_VERSION_META_PERIODES,
            verifier_version=lambda attendue, servie: self._verifier_version(attendue=attendue, servie=servie),
            raise_for_status=self._raise_for_status,
        )

    def prestations(
        self,
        *,
        rsc: list[str] | None = None,
    ) -> JsonlStream[PrestationF15]:
        """Flux JSONL typé des prestations F15 à refacturer (contrat v1, pull-tout).

        Le serveur streame **toutes** les lignes `unite='UNITE'` du F15, sans
        fenêtre temporelle ni pagination — le volume est faible (~une par PDL)
        et la dédup vit chez le consommateur, par `reference`
        (souscriptions_odoo#37, ADR 0009 côté addon).

        Args:
            rsc: filtre optionnel sur une liste de `ref_situation_contractuelle`.

        Returns:
            Un `JsonlStream[PrestationF15]`, à consommer en context-manager :

            ```python
            with client.prestations() as stream:
                for presta in stream:
                    ...
            ```
        """
        params: dict[str, object] = {}
        if rsc:
            params["rsc"] = rsc

        return JsonlStream(
            client=self._http,
            method="GET",
            url=f"{self.url}/facturation/prestations",
            params=params or None,
            headers=self._headers,
            validateur=PrestationF15.model_validate,
            version_attendue=CONTRAT_VERSION_PRESTATIONS,
            verifier_version=lambda attendue, servie: self._verifier_version(attendue=attendue, servie=servie),
            raise_for_status=self._raise_for_status,
        )

    def chronologie(
        self,
        *,
        pdl: str | None = None,
        rsc: str | None = None,
        page_size: int | None = None,
    ) -> JsonlStream[LigneFrise]:
        """Flux JSONL de la frise d'un point (`pdl`) **ou** d'un contrat (`rsc`) — contrat v1.

        Chaque ligne se résout en son sous-type via l'union discriminée
        `LigneChronologie` (`LigneEvenement | LigneReleve | LignePeriodeEnergie`).
        Faits + verdicts, **sans montant tarifaire** (différenciateur vs
        méta-périodes). Pas de pagination ; `contract_version`/`grain` en en-têtes.

        Le grain est validé **côté client** (`pdl` XOR `rsc`) — un `ValueError`
        est levé *avant* toute requête (miroir du 422 serveur).

        Args:
            pdl: grain point — toute l'histoire du PDL (RSC successives + charnières).
            rsc: grain contrat — une tenure bornée entrée→sortie.
            page_size: indication optionnelle de taille de lot serveur (hint).

        Raises:
            ValueError: si ni `pdl` ni `rsc`, ou si les deux sont fournis (XOR).
        """
        if (pdl is None) == (rsc is None):
            raise ValueError("Fournir exactement un grain : `pdl` (point) XOR `rsc` (contrat).")

        params: dict[str, object] = {}
        if pdl is not None:
            params["pdl"] = pdl
        if rsc is not None:
            params["rsc"] = rsc
        if page_size is not None:
            params["page_size"] = page_size

        return JsonlStream(
            client=self._http,
            method="GET",
            url=f"{self.url}/facturation/chronologie",
            params=params or None,
            headers=self._headers,
            validateur=valider_ligne_chronologie,
            version_attendue=CONTRAT_VERSION_CHRONOLOGIE,
            verifier_version=lambda attendue, servie: self._verifier_version(attendue=attendue, servie=servie),
            raise_for_status=self._raise_for_status,
        )

    def turpe_variable(
        self,
        lignes: list[LigneTurpeVariable | dict],
    ) -> list[ResultatTurpeVariable]:
        """Valorise un lot d'assiettes TURPE variable — **POST RPC** (pas un stream).

        Petit calcul stateless, batch POST : un round-trip pour tout le lot. Chaque
        résultat porte `turpe_variable_eur` **ou** un `error`, **apparié à l'entrée
        par l'`id` opaque** ré-émis (jamais positionnel — un serveur libre de
        réordonner reste correct). La garde de version s'applique (en-tête).

        Args:
            lignes: lot de `LigneTurpeVariable` (ou de dicts validés en
                `LigneTurpeVariable`) — `{id, formule_tarifaire_acheminement, debut,
                energie_*_kwh}` (7 cadrans nullables).

        Returns:
            Liste de `ResultatTurpeVariable` (autant que d'entrées). Pour un
            appariement explicite : `{r.id: r for r in resultats}`.
        """
        requete = TurpeVariableRequest(
            lignes=[
                ligne if isinstance(ligne, LigneTurpeVariable) else LigneTurpeVariable.model_validate(ligne)
                for ligne in lignes
            ]
        )
        response = self._http.post(
            f"{self.url}/facturation/turpe-variable",
            content=requete.model_dump_json(),
            headers={**self._headers, "Content-Type": "application/json"},
        )
        self._raise_for_status(response)

        version_servie = response.headers.get("X-Contract-Version")
        if version_servie is not None:
            self._verifier_version(attendue=CONTRAT_VERSION_TURPE_VARIABLE, servie=int(version_servie))

        corps = response.json()
        return [ResultatTurpeVariable.model_validate(r) for r in corps["results"]]

    def resoudre_rsc(self, ids: list[str]) -> list[ResultatResolutionRsc]:
        """Résout un lot d'`id_Affaire` en `ref_situation_contractuelle` — **POST RPC**.

        Petit recoupement stateless (X12 ⨝ C15), batch POST : un round-trip pour tout le
        lot. Chaque résultat porte `ref_situation_contractuelle` **ou** un `error`,
        **apparié à l'entrée par l'`id_affaire` opaque** ré-émis (jamais positionnel — un
        serveur libre de réordonner reste correct). La garde de version s'applique (en-tête).

        Args:
            ids: lot d'`id_Affaire` (Id_Affaire Enedis) à résoudre.

        Returns:
            Liste de `ResultatResolutionRsc` (autant que d'entrées). Pour un appariement
            explicite : `{r.id_affaire: r for r in resultats}`.
        """
        requete = ResolutionRscRequest(ids=list(ids))
        response = self._http.post(
            f"{self.url}/facturation/rsc",
            content=requete.model_dump_json(),
            headers={**self._headers, "Content-Type": "application/json"},
        )
        self._raise_for_status(response)

        version_servie = response.headers.get("X-Contract-Version")
        if version_servie is not None:
            self._verifier_version(attendue=CONTRAT_VERSION_RSC, servie=int(version_servie))

        corps = response.json()
        return [ResultatResolutionRsc.model_validate(r) for r in corps["results"]]

    def provision_estimation(self, pdl: str) -> RapportProvision:
        """Estime la provision d'énergie d'un lissé depuis R67 — **GET RPC** (#487/#630).

        Petite lecture stateless, un round-trip : le serveur dérive l'estimation
        **cœur-pure** depuis `flux_r67` (cold-start, ADR-0048), en kWh (annuel par
        cadran + provision mensuelle `/12` plate) + couverture / profondeur / qualité
        / signal alertable. `trouve == False` (estimation `None`) si le PDL n'a aucune
        période R67 dans la fenêtre de 12 mois. **Zéro €** (ADR-0016/0027).

        Si `flux_r67` n'est pas (encore) matérialisé, le serveur répond 503 avec
        `X-Error-Kind: precondition` — `_raise_for_status` lève `PreconditionNonRemplie`
        (message actionnable : déclencher une demande M023 sur le portail SGE).

        Args:
            pdl: point de livraison à estimer.

        Returns:
            `RapportProvision` : `{pdl, as_of, trouve, estimation}`.
        """
        response = self._http.get(
            f"{self.url}/provision/estimation",
            params={"pdl": pdl},
            headers=self._headers,
        )
        self._raise_for_status(response)

        version_servie = response.headers.get("X-Contract-Version")
        if version_servie is not None:
            self._verifier_version(attendue=CONTRAT_VERSION_PROVISION, servie=int(version_servie))

        return RapportProvision.model_validate(response.json())

    def declaration_cta_xlsx(self, trimestre: str | None = None) -> bytes:
        """Déclaration CTA parc entier en XLSX — octets du document servi par l'API (#651).

        Onglets Résumé (avec l'empreinte du trimestre) / Par taux / Détail : le
        document de référence servi par l'API, à enregistrer tel quel. Le cœur structuré est
        `ElectricoreArrowClient.declaration_cta()` (extra `[arrow]`).

        Args:
            trimestre: "YYYY-TN", qui doit être terminé, sinon `PreconditionNonRemplie`.
                Défaut : tous les trimestres terminés.
        """
        response = self._http.get(
            f"{self.url}/taxes/cta/declaration.xlsx",
            params={"trimestre": trimestre} if trimestre else {},
            headers=self._headers,
        )
        self._raise_for_status(response)
        return response.content

    def sorties(self, rsc: list[str]) -> list[LigneSortie]:
        """Sorties du périmètre pour un lot de RSC — **POST RPC** (pas un stream).

        Fin de souscription gouvernée par le fait C15 (souscriptions_odoo#21, ADR 0031
        côté addon) : une RSC encore présente ou inconnue **n'apparaît simplement pas**
        dans la réponse — pas d'erreur, c'est le cas nominal « pas sortie ». Le filtre
        RSC est à la requête : la liste vient de l'appelant (l'autorité du « à nous »
        est la souscription Odoo). `date_sortie` est un jour civil demi-ouvert
        (ADR-0042/0052) : la RSC est absente du périmètre dès ce jour — la conversion
        en « dernier jour servi » appartient à l'appelant.

        Args:
            rsc: lot de `ref_situation_contractuelle` à interroger.

        Returns:
            Une `LigneSortie` par RSC **sortie** — sous-ensemble du lot envoyé, jamais
            plus, jamais dans un ordre garanti par rapport à l'entrée.
        """
        requete = SortiesRequest(rsc=list(rsc))
        response = self._http.post(
            f"{self.url}/perimetre/sorties",
            content=requete.model_dump_json(),
            headers={**self._headers, "Content-Type": "application/json"},
        )
        self._raise_for_status(response)

        version_servie = response.headers.get("X-Contract-Version")
        if version_servie is not None:
            self._verifier_version(attendue=CONTRAT_VERSION_SORTIES, servie=int(version_servie))

        corps = response.json()
        return [LigneSortie.model_validate(r) for r in corps["sorties"]]

    def etat_enedis(self, rsc: list[str]) -> EtatEnedis:
        """État Enedis de **toutes** les RSC de l'appelant, en un seul appel — **POST RPC** (#783).

        Enedis est la vérité terrain (ADR-0059) : l'appelant recopie, rien n'est comparé.
        Une RSC inconnue revient avec `connue = False` ; une valeur qu'Enedis ne donne pas
        est `None`, et l'appelant garde la sienne.

        Envoyer toutes ses RSC d'un coup : `points_sans_contrat` est la différence entre le
        périmètre en service et ce lot, un lot partiel la fausserait.

        Args:
            rsc: toutes les `ref_situation_contractuelle` de l'appelant.

        Raises:
            IngestionEnCours: ingestion en cours, à réessayer dans quelques minutes.
            PreconditionNonRemplie: base incomplète — jamais un état partiel.
        """
        response = self._http.post(
            f"{self.url}/perimetre/etat-enedis",
            content=EtatEnedisRequest(rsc=list(rsc)).model_dump_json(),
            headers={**self._headers, "Content-Type": "application/json"},
        )
        self._raise_for_status(response)

        version_servie = response.headers.get("X-Contract-Version")
        if version_servie is not None:
            self._verifier_version(attendue=CONTRAT_VERSION_ETAT_ENEDIS, servie=int(version_servie))

        return EtatEnedis.model_validate(response.json())

    def sante(self, mois: str | None = None, sujet: str | None = None, code: str | None = None) -> Sante:
        """Signalements du mois — GET `/sante` (#786, ADR-0060).

        Des faits sans gravité : à l'appelant de ranger chaque code (retenir, alerter,
        ignorer) ; un code inconnu reste un fait à montrer. Rien n'est mémorisé côté
        serveur : un signalement disparaît avec sa cause.

        Args:
            mois: `YYYY-MM-DD` ; `None` → dernier mois disponible (rendu dans `Sante.mois`).
            sujet: ne garder qu'un type de sujet (`contrat_mois`, `flux`, …).
            code: ne garder qu'un code (`borne_manquante`, …).

        Returns:
            `Sante` ; `signalements` vide = rien à signaler.
        """
        params = {k: v for k, v in (("mois", mois), ("sujet", sujet), ("code", code)) if v is not None}
        response = self._http.get(f"{self.url}/sante", params=params, headers=self._headers)
        self._raise_for_status(response)

        version_servie = response.headers.get("X-Contract-Version")
        if version_servie is not None:
            self._verifier_version(attendue=CONTRAT_VERSION_SANTE, servie=int(version_servie))

        return Sante.model_validate(response.json())
